# Solution – 07_LoadBalancing / ex1 (C#) – WRR and least connections

| File | Content |
|------|---------|
| `Library.csproj` | .NET 10 web project (ASP.NET Core minimal API), assembly `Library` |
| `Program.cs` | endpoints `GET /books`, `PUT /books/{isbn}/borrow`, `GET /metrics`; header `X-Instance`; `LIBRARY_DELAY_MS` |
| `Book.cs` | records `Book`, `ErrorMessage` |
| `BookStore.cs` | in-memory store (5 books), atomic borrow with `ConcurrentDictionary.TryUpdate` |
| `Metrics.cs` | simulated "memory" metric, reset every 3 minutes (`BackgroundService` + `PeriodicTimer`) |
| `openresty/lua/lb.lua` | poller, algorithms `memory`, `wrr`, `least_conn`, status |
| `openresty/nginx.conf` | `env LB_ALGORITHM`, `lua_package_path`, shared dict `lb`, calls into `lb.lua`, `log_by_lua`, 1 worker |
| `openresty/Dockerfile` | OpenResty + `lua-resty-http` |
| `docker-compose.yml` | `build` (profile `build`), library1..3 (library3 delay 300 ms), `openresty`, helpers `client`, `load` |

The Lua file is mounted: after a change `docker compose restart openresty` is enough (no rebuild).
After a change of the C# code: `docker compose run --rm build`, then `docker compose restart library1 library2 library3`.

## Run

See the test in `../README.md`. Output (shape) of `load 6 20` with `least_conn`:

```
== 6 clients x 20 calls, calls per library
     55 library1
     52 library2
     13 library3
== GET /lb/status
{"algorithm":"least_conn","libraries":[{"name":"library1","conns":0,"weight":5,...},...]}
```

(The numbers differ from run to run.)

## Answers

- Smooth WRR spreads the picks: a burst of 5 requests to one server can overload it while others are idle.
- With one request at a time all counters are 0 when the balancer picks; the tie goes to the first library.
  Not bad – there is no load to balance. Real least-connections balancers break ties randomly or round robin.
- WRR: each worker has its own `current` table, so the global order is a mix of the workers' orders (the ratio stays
  about right). Least connections: the counters are in the shared dict, so all workers see the same numbers.
- `log_by_lua` still runs for aborted requests. On reload the shared dict is kept but in-flight requests of old
  workers finish there – the counter can drift a little; a periodic reset or a TTL would fix it.
- Weighted least connections (connections / weight), or least response time.
- `Thread.Sleep` blocks a thread-pool thread for 300 ms. Under parallel load the pool runs out of free threads and
  grows only slowly, so all requests of that library wait longer (thread-pool starvation). `await Task.Delay` frees
  the thread while waiting.
