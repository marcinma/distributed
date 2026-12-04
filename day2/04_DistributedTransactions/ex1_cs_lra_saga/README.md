# 04_DistributedTransactions / ex1 (C#) – A saga with the LRA coordinator



## How LRA works (HTTP)

```
client ─POST /loans─► loan-service (orchestrator)
                         │  1. POST {coordinator}/start?ClientID=loan-service   ─► 201, body = LRA id (a URL)
                         │  2. PUT book-service/books/{isbn}/borrow      header Long-Running-Action: {LRA id}
                         │        book-service: PUT {LRA id}  Link: <http://book-service:8080/books/compensate>; rel="compensate",
                         │                                          <http://book-service:8080/books/complete>; rel="complete"
                         │  3. PUT member-service/members/{id}/loans/{isbn}   (same header, member-service joins the same way)
                         │  4. ok    ─► PUT {LRA id}/close   ─► coordinator: PUT .../complete   on each participant
                         └─    error ─► PUT {LRA id}/cancel  ─► coordinator: PUT .../compensate on each participant
                                        (callbacks carry the header Long-Running-Action: {LRA id}; answer 200 "Compensated")
```



## Small example

```csharp
// Participant: join first, then do the step; remember "LRA -> what I did" for the compensation
app.MapPut("/seats/{seat}/reserve", async (string seat, HttpRequest request, LraClient lra) =>
{
    var lraId = Lra.IdOf(request)!;
    await lra.JoinAsync(lraId, new Uri("http://seat-service:8080/seats/compensate"),
                               new Uri("http://seat-service:8080/seats/complete"));
    reservedIn[lraId.ToString()] = seat;
    return Results.Ok();
});

app.MapPut("/seats/compensate", (HttpRequest request) =>
{
    if (reservedIn.TryRemove(Lra.IdOf(request)!.ToString(), out var seat)) Free(seat);   // second call: nothing to do
    return Results.Text("Compensated");
});
```

## Task

1. `Library.Lra` (class library): `LraClient` – `StartAsync`, `JoinAsync` (Link header), `CloseAsync`, `CancelAsync`;
   header names; `Lra.IdOf(request)`.
2. **book-service**: `GET /books`; `PUT /books/{isbn}/borrow` (join, then 404 / 409 as usual);
   `PUT /books/compensate` gives the book back, `PUT /books/complete` cleans up. Remember *LRA id → ISBN*.
3. **member-service**: `GET /members`; `PUT /members/{id}/loans/{isbn}` (join; 409 `LIMIT_REACHED` with 2 books);
   compensate removes the loan, complete cleans up.
4. **loan-service**: `POST /loans {"memberId","isbn"}` – start, book first, then member; a failed step → cancel and
   return its status code; otherwise close → `201`.
5. `docker-compose.yml`: `lra-coordinator` (`quay.io/jbosstm/lra-coordinator:latest`), build, the three services
   (`Lra__SelfUrl` = how the **coordinator** reaches the service), curl helpers `loan` and `state`.

### Test

```bash
docker compose up -d build --wait
docker compose up -d loan-service --wait
docker compose run --rm loan anna 978-0134685991      # 201 BORROWED
docker compose run --rm loan anna 978-0132350884      # 201 BORROWED
docker compose run --rm loan anna 978-0201633610      # 409 LIMIT_REACHED -> LRA cancelled
docker compose run --rm state                         # Design Patterns is NOT borrowed (compensated)
docker compose logs book-service | grep -E "COMPENSATE|COMPLETE"
docker compose run --rm loan piotr 978-0134685991     # 409 already borrowed – step 1 fails, nothing to undo
curl -s http://localhost:50000/lra-coordinator        # LRAs not finished (should be empty)
docker compose down
```

### Questions

- Same as `../ex1_lra_saga`: order of events in the logs, what others see between step 1 and the compensation,
  idempotent callbacks, library or member first, the coordinator vs. 02_Pekko/ex3.
- The participant joins **before** it does its step. What could go wrong if it joined **after** the step?
- `Lra__SelfUrl` is `http://book-service:8080`, not `localhost`. Why?


