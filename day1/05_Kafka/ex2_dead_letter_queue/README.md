# 05_Kafka / ex2 – Poison messages and a dead letter queue

**Goal:** one broken message must not stop the library. By default Quarkus Messaging uses the failure
strategy `fail`: if the processing method throws, the whole incoming channel stops and **no** later
request is handled. You add input validation and a *dead letter queue* (DLQ): broken messages go to an
extra topic with the reason in the headers, and the service goes on.

Start from your ex1 result or `../ex1_return_over_kafka/solution`.

## Small example

```java
@Incoming("renew-requests")
@Outgoing("renew-results")
public Record<String, RenewResult> renew(RenewRequest request) {
    if (request.requestId() == null) {
        throw new IllegalArgumentException("requestId is missing");   // -> message is "nacked"
    }
    ...
}
```

```properties
# fail (default) | ignore | dead-letter-queue
mp.messaging.incoming.renew-requests.failure-strategy=dead-letter-queue
mp.messaging.incoming.renew-requests.dead-letter-queue.topic=renew-requests-dlq
mp.messaging.incoming.renew-requests.dead-letter-queue.key.serializer=org.apache.kafka.common.serialization.StringSerializer
mp.messaging.incoming.renew-requests.dead-letter-queue.value.serializer=io.quarkus.kafka.client.serialization.ObjectMapperSerializer
```

The DLQ record has the same key and value as the original message, plus headers such as
`dead-letter-reason` (the exception message) and `dead-letter-topic` / `-partition` / `-offset`.

## Task

1. Write `RequestValidator.check(requestId, isbn)`: a missing or blank `requestId` or `isbn` throws an
   `InvalidRequestException`. (An unknown ISBN like `123` is **not** broken – it still gets `NOT_FOUND`.)
2. Call it at the start of `BorrowProcessor.borrow` and `ReturnProcessor.returnBook`.
3. **Try it without DLQ first:** build, start, send a broken request (see below), then a normal
   `docker compose run --rm client`. What happens? Look at `docker compose logs library-service`.
4. Configure the DLQ for both incoming channels (`borrow-requests-dlq`, `return-requests-dlq`) and let
   `kafka-init` create the two topics.
5. Repeat the test: the broken request goes to the DLQ, the normal client works.

### Test

```bash
docker compose run build
docker compose up -d library-service

# Broken borrow request: no requestId
echo '978-0134685991|{"isbn":"978-0134685991"}' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic borrow-requests \
  --property parse.key=true --property key.separator='|'

# The service still works
docker compose run --rm client 978-0134685991            # BORROWED

# The broken message, with the reason in the headers
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic borrow-requests-dlq --from-beginning --property print.key=true --property print.headers=true \
  --timeout-ms 5000

docker compose down
```


### Questions

- Without DLQ (step 3): the client gets no answer (timeout, exit code 2). Why does a restart of
  `library-service` not help? (Hint: offset of the broken message.)
- Who reads the DLQ? Name two things a team can do with the messages in it.
- Should a request for an unknown ISBN go to the DLQ? Why not?
- What is the difference between the strategies `ignore` and `dead-letter-queue`?

