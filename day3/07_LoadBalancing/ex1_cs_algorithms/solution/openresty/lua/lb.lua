-- Load balancing algorithms for the library (exercise 07/ex1).
--
--   memory      lowest "memory" metric (the base example: GET /metrics every second)
--   wrr         smooth weighted round robin (the algorithm of nginx itself), weights in WEIGHTS
--   least_conn  fewest requests in progress (counter per library in the shared dict)
--
-- Choose with the environment variable LB_ALGORITHM (default wrr).
-- Used by nginx.conf: init_worker -> start_poller(), balancer -> balance(), log -> done(), /lb/status -> status().

local balancer = require "ngx.balancer"
local http     = require "resty.http"
local resolver = require "resty.dns.resolver"
local cjson    = require "cjson.safe"

local M = {}

M.BACKENDS  = { "library1", "library2", "library3" }   -- docker compose service names
M.PORT      = 8080
M.WEIGHTS   = { library1 = 5, library2 = 3, library3 = 1 }
M.ALGORITHM = os.getenv("LB_ALGORITHM") or "wrr"       -- needs "env LB_ALGORITHM;" in nginx.conf

local POLL_INTERVAL = 1              -- seconds
local DNS_SERVER    = "127.0.0.11"   -- Docker's internal DNS
local WORST         = 1e9            -- memory value of a library that does not answer

-- Shared between all workers: "<name>:ip", "<name>:memory", "conns:<name>"
local dict = ngx.shared.lb

---------------------------------------------------------------------------------------------------
-- Poller (from the base example): name -> IP, and the memory metric. Runs in worker 0 only.
---------------------------------------------------------------------------------------------------

local function resolve(name)
    local r, err = resolver:new{ nameservers = { DNS_SERVER }, retrans = 2, timeout = 500 }
    if not r then return nil, err end
    local answers, qerr = r:query(name, { qtype = r.TYPE_A })
    if not answers then return nil, qerr end
    if answers.errcode then return nil, answers.errstr end
    for _, a in ipairs(answers) do
        if a.address then return a.address end
    end
    return nil, "no A record"
end

local function poll_one(name)
    local ip, err = resolve(name)
    if not ip then
        ngx.log(ngx.WARN, "dns ", name, ": ", err)
        dict:delete(name .. ":ip")
        dict:set(name .. ":memory", WORST)
        return
    end
    dict:set(name .. ":ip", ip)

    local c = http.new()
    c:set_timeout(500)
    local res, herr = c:request_uri("http://" .. ip .. ":" .. M.PORT .. "/metrics")
    local data   = res and res.status == 200 and cjson.decode(res.body)
    local memory = data and tonumber(data.memory)
    if not memory then
        ngx.log(ngx.WARN, "metrics ", name, ": ", herr or (res and res.status) or "bad body")
    end
    dict:set(name .. ":memory", memory or WORST)
end

function M.start_poller()
    if ngx.worker.id() ~= 0 then return end
    local poll
    poll = function(premature)
        if premature then return end
        for _, name in ipairs(M.BACKENDS) do
            local ok, err = pcall(poll_one, name)
            if not ok then ngx.log(ngx.ERR, "poll ", name, ": ", err) end
        end
        local ok, err = ngx.timer.at(POLL_INTERVAL, poll)
        if not ok then ngx.log(ngx.ERR, "timer: ", err) end
    end
    ngx.timer.at(0, poll)
end

---------------------------------------------------------------------------------------------------
-- Algorithms. Each one gets the list of libraries that have an IP: { {name=..., ip=...}, ... }
---------------------------------------------------------------------------------------------------

local function available()
    local list = {}
    for _, name in ipairs(M.BACKENDS) do
        local ip = dict:get(name .. ":ip")
        if ip then list[#list + 1] = { name = name, ip = ip } end
    end
    return list
end

-- 1. Lowest memory metric
local function pick_memory(list)
    local best, best_mem
    for _, b in ipairs(list) do
        local mem = dict:get(b.name .. ":memory") or WORST
        if not best or mem < best_mem then best, best_mem = b, mem end
    end
    return best
end

-- 2. Smooth weighted round robin. Every pick: current += weight for all; take the highest current;
--    subtract the total weight from the winner. Weights 5,3,1 -> 9 picks: 5x library1, 3x library2, 1x library3,
--    spread out (not 5 in a row). State per nginx worker (a Lua table, not shared).
local current = {}
local function pick_wrr(list)
    local total, best = 0, nil
    for _, b in ipairs(list) do
        local w = M.WEIGHTS[b.name] or 1
        current[b.name] = (current[b.name] or 0) + w
        total = total + w
        if not best or current[b.name] > current[best.name] then best = b end
    end
    current[best.name] = current[best.name] - total
    return best
end

-- 3. Least connections: requests in progress per library, counted in the shared dict
--    (+1 in balance(), -1 in done()). Ties -> first in the list.
local function pick_least_conn(list)
    local best, best_conns
    for _, b in ipairs(list) do
        local conns = dict:get("conns:" .. b.name) or 0
        if not best or conns < best_conns then best, best_conns = b, conns end
    end
    return best
end

local PICKERS = { memory = pick_memory, wrr = pick_wrr, least_conn = pick_least_conn }

---------------------------------------------------------------------------------------------------
-- nginx phases
---------------------------------------------------------------------------------------------------

-- balancer_by_lua: choose the peer for this request
function M.balance()
    local list = available()
    if #list == 0 then
        ngx.log(ngx.ERR, "no library available")
        return ngx.exit(502)
    end

    local pick = PICKERS[M.ALGORITHM] or pick_wrr
    local b = pick(list)

    ngx.ctx.backend = b.name                       -- for done() in the log phase
    dict:incr("conns:" .. b.name, 1, 0)

    local ok, err = balancer.set_current_peer(b.ip, M.PORT)
    if not ok then
        ngx.log(ngx.ERR, "set_current_peer: ", err)
        return ngx.exit(500)
    end
end

-- log_by_lua: the request is finished (also on errors) -> one connection less
function M.done()
    local name = ngx.ctx.backend
    if name then dict:incr("conns:" .. name, -1, 0) end
end

-- GET /lb/status
function M.status()
    local out = { algorithm = M.ALGORITHM, libraries = {} }
    for _, name in ipairs(M.BACKENDS) do
        local mem = dict:get(name .. ":memory")
        out.libraries[#out.libraries + 1] = {
            name   = name,
            ip     = dict:get(name .. ":ip") or cjson.null,
            weight = M.WEIGHTS[name] or 1,
            conns  = dict:get("conns:" .. name) or 0,
            memory = (mem ~= nil and mem ~= WORST) and mem or cjson.null,
        }
    end
    return cjson.encode(out)
end

return M
