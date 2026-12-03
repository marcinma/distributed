# 03_REST / ex2 (C#) – `POST /books` with validation


## Small example

```csharp
builder.Services.AddValidation();

public sealed record NewMember
{
    [Required] public string? MemberId { get; init; }
    [Required, EmailAddress] public string? Email { get; init; }
}

app.MapPost("/members", Results<Created<Member>, Conflict<ErrorMessage>> (NewMember m, MemberStore members) =>
{
    var created = members.Add(m.MemberId!, m.Email!);
    return TypedResults.Created($"/members/{created.MemberId}", created);   // 201 + Location header
}).ProducesValidationProblem();
```

The validation runs **before** the handler. A violation answers `400` and the handler is not called.

## Task

1. `NewBook` with `Isbn` (required, format `\d{3}-\d{10}`) and `Title` (required, at most 200 characters).
   Use nullable properties: a missing field then becomes a `[Required]` error and not a JSON error.
2. `builder.Services.AddValidation()` in `Program.cs`.
3. In `BookStore`: `Book? Find(isbn)` and `AddBook(isbn, title)` with `TryAdd`; duplicate →
   new `BookAlreadyExistsException`.
4. Endpoints: `GET /books/{isbn}` → 200, 404; `POST /books` → 201 + `Location`, 400, 409.
5. Optional: curl service `client-add`.

### Test

```bash
docker compose run --rm build
docker compose up -d library-server --wait

# 201 + Location header
curl -s -i -X POST http://localhost:8080/books \
  -H 'Content-Type: application/json' \
  -d '{"isbn":"978-0135957059","title":"The Pragmatic Programmer"}'

# Follow the Location
curl -s -i http://localhost:8080/books/978-0135957059

# Same again -> 409
curl -s -i -X POST http://localhost:8080/books \
  -H 'Content-Type: application/json' \
  -d '{"isbn":"978-0135957059","title":"The Pragmatic Programmer"}'

# Invalid -> 400 with the list of wrong fields
curl -s -i -X POST http://localhost:8080/books \
  -H 'Content-Type: application/json' \
  -d '{"isbn":"12345","title":""}'

docker compose down
```

On Windows PowerShell use `curl.exe` and put the JSON in a file: `-d '@book.json'`. Or use http://localhost:8080/swagger.

### Questions

- Same as `../ex2_add_book`: why `201`, what is `Location` for, is a repeated `POST` harmful, where is the
  new book after a restart?
- Compare the `400` body of Quarkus and of ASP.NET Core. Which one is a standard (hint: RFC 9457)?
- Why `string?` properties and not `string`? Send `{"isbn":"978-0135957059"}` and compare.

## Solution

`solution/` – complete project (copy of `../ex1_cs_return_book/solution` plus the changes in `solution/README.md`).
