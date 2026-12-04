# 07_LoadBalancing / ex1 (C#) – More algorithms in Lua: weighted round robin, least connections

**Goal:** the base example always picks the library with the lowest "memory" metric. Write two classic algorithms
in Lua and switch between them with an environment variable:

- **weighted round robin (WRR)** – library1 is a big machine (weight 5), library2 medium (3), library3 small (1),
- **least connections** – send the request to the library with the fewest requests **in progress**. It adapts by
  itself when one library is slow.

The libraries are a C# service (ASP.NET Core minimal API, .NET 10). The load balancer is OpenResty (nginx + Lua).

Time: about 60 minutes. Start from the base load balancer example (three library instances, OpenResty picks the
lowest memory metric).

## Algorithms

**Smooth WRR** (the nginx algorithm): for every pick add each weight to its `current` value, take the highest
`current`, subtract the total weight from the winner.

| pick | current before (l1, l2, l3) | winner | after |
|------|-----------------------------|--------|-------|
| 1 | 5, 3, 1 | l1 | -4, 3, 1 |
| 2 | 1, 6, 2 | l2 | 1, -3, 2 |
| 3 | 6, 0, 3 | l1 | -3, 0, 3 |
| 4 | 2, 3, 4 | l3 | 2, 3, -5 |
| … | | | 9 picks: l1 l2 l1 l3 l1 l2 l1 l2 l1 |

**Least connections**: counter per library in the shared dict – `+1` when the balancer picks it
(`balancer_by_lua`), `-1` when the request is finished (`log_by_lua`, runs also after errors).

## Small example

```lua
-- round robin (no weights), state per nginx worker
local i = 0
function pick(list)
    i = i % #list + 1
    return list[i]
end
```

```nginx
location / {
    proxy_pass http://backends;
    log_by_lua_block { ngx.shared.lb:incr("conns:" .. ngx.ctx.backend, -1, 0) }
}
```

## Task

1. Move the Lua code into a module `openresty/lua/lb.lua` (mounted to `/etc/nginx/lua`, `lua_package_path`) with
   `start_poller()`, `balance()`, `done()`, `status()`.
2. Algorithms `memory` (the existing one), `wrr` (weights 5/3/1), `least_conn`. `LB_ALGORITHM` env (needs
   `env LB_ALGORITHM;` in `nginx.conf`), default `wrr`. `/lb/status` shows algorithm, weights, connections.
3. C#: environment variable `LIBRARY_DELAY_MS` – `GET /books` waits that long (`await Task.Delay`). library3 gets
   300 ms.
4. Compose: mount the Lua folder, pass `LB_ALGORITHM`; helper `load [clients] [calls]` (parallel clients).

### Test

```bash
docker compose run --rm build                               # dotnet publish -> out/
docker compose up -d
docker compose run --rm client 18 0.05                      # wrr: about 10 / 6 / 2
docker compose run --rm load 6 20                           # wrr: still 5:3:1, although library3 is slow
LB_ALGORITHM=least_conn docker compose up -d openresty
docker compose run --rm load 6 20                           # library3 gets much less
docker compose run --rm client 18 0.05                      # sequential: never more than 1 in progress
LB_ALGORITHM=memory docker compose up -d openresty          # the base behaviour
docker compose down
```

### Questions

- Why "smooth" WRR? What is the problem with sending 5 requests in a row to library1?
- With sequential calls (`client`), least connections sends everything to library1. Why? Is that bad?
- `worker_processes 1` is set. What changes for WRR and for least connections with 4 workers?
- The connection counter is decreased in `log_by_lua`. What happens to it when the client closes the connection
  early? When nginx reloads?
- Which algorithm would you use when the libraries have different hardware **and** variable response times?
- The delay uses `await Task.Delay`, not `Thread.Sleep`. What would `Thread.Sleep` do to the other requests of a
  slow library under parallel load?

## Solution

`solution/` – complete project, see `solution/README.md`.
