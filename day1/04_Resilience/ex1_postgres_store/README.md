# 04_Resilience / ex1 – Move the books from memory to PostgreSQL

**Goal:** the library loses all borrows on every restart, because the books are in a `ConcurrentHashMap`.
Store them in PostgreSQL instead. This is the first resilience step: **state must survive a crash or a
restart**. The REST API does not change – only `BookStore` does.



## Small example

An entity with Panache, and a Flyway migration that creates the table:

```java
@Entity
@Table(name = "members")
public class MemberEntity extends PanacheEntityBase {     // static helpers: findById, listAll, persist, ...
    @Id public String memberId;
    public String email;
}

@Transactional                                            // one DB transaction per call
public void changeEmail(String id, String email) {
    MemberEntity m = MemberEntity.findById(id);
    m.email = email;                                      // no save() needed: UPDATE at commit
    //
    BookEntity e = new BookEntity();
   e.isbn = isbn;
}
```

`src/main/resources/db/migration/V1__create_members.sql`:

```sql
CREATE TABLE members (member_id VARCHAR(20) PRIMARY KEY, email VARCHAR(200));
```

`application.properties`:

```properties
quarkus.datasource.db-kind=postgresql
quarkus.datasource.jdbc.url=jdbc:postgresql://localhost:5432/library
quarkus.flyway.migrate-at-start=true
```

```yaml
    environment:
      POSTGRES_DB: library
      POSTGRES_USER: library
      POSTGRES_PASSWORD: library

    volumes:
      - library-pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "library", "-d", "library"]
      interval: 2s
      timeout: 2s
      retries: 30
```

## Task

1. In `pom.xml`  `quarkus-hibernate-orm-panache`, `quarkus-jdbc-postgresql`, `quarkus-flyway`.
2. Write `db/migration/V1__create_books.sql`: table `books` (`isbn` primary key, `title`, `borrowed`)
   and the 5 books .
3. Write `BookEntity` (`@Entity`, table `books`) with a method `toBook()` – the API keeps returning
   the record `Book`, so the JSON does not change.
4. Rewrite `BookStore` with Panache. **Keep all public methods and exceptions**
   (`list`, `find`, `addBook`, `borrow`, `returnBook`), so `LibraryResource` stays the same.
   Methods that change data get `@Transactional`.
5. Configure the datasource (user/password/database `library`) and switch off Dev Services
   (`quarkus.datasource.devservices.enabled=false`).
6. In `docker-compose.yml` add a `postgres:17` service with a healthcheck (`pg_isready`) and a named
   volume, and set `QUARKUS_DATASOURCE_JDBC_URL=jdbc:postgresql://postgres:5432/library` for the server.

### Test

```bash
docker compose up -d build
docker compose logs -f build
docker compose up -d library-server --wait
curl -s -X PUT http://localhost:8080/books/978-0134685991/borrow
docker compose restart library-server                        # wait until "healthy": docker compose ps
curl -s http://localhost:8080/books                          # Effective Java is still borrowed
docker compose exec postgres psql -U library -c "select * from books order by isbn"
docker compose down                                          # data stays in the volume
docker compose up -d && curl -s http://localhost:8080/books  # still borrowed
docker compose down -v                                       # removes the data, too
```

### Questions

- `LibraryResource` did not change. Which design decision in 03_REST made that possible?
- What happens on start-up if Flyway finds `V1` already applied? And if you change `V1__...sql` later?


## Notes

- `library`/`library` are local workshop credentials. In TEST/PROD the password comes from environment
  variables or a secret store (`QUARKUS_DATASOURCE_PASSWORD`), never from a file in Git.


