# 05_Kafka / ex1 – Return a book over Kafka

**Goal:** add the "return" operation to the Kafka library: a new pair of topics
`return-requests` → `return-results` and a new processor in `library-service`. After this, the library
system offers the full borrow cycle over gRPC, REST and Kafka.


## Kafka

 `kafka-init` in `docker-compose.yml` – creates the topics

```yaml
  kafka:
    image: apache/kafka:4.1.1
    ports:
      - "9094:9094"          # EXTERNAL listener for tools / apps running on the host
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      # Two client listeners: INTERNAL for containers (kafka:9092), EXTERNAL for the host (localhost:9094).
      # CONTROLLER is used only by the KRaft controller itself.
      KAFKA_LISTENERS: INTERNAL://:9092,EXTERNAL://:9094,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:9094
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      # Only one broker -> internal topics can have only 1 copy
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      # Consumer groups start at once (default waits 3 s) -> faster client runs
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
    healthcheck:
      test: ["CMD", "/opt/kafka/bin/kafka-broker-api-versions.sh", "--bootstrap-server", "kafka:9092"]
      interval: 5s
      timeout: 10s
      retries: 30

  kafka-init:
    image: apache/kafka:4.1.1
    depends_on:
      kafka:
        condition: service_healthy
    entrypoint:
      - bash
      - -c
      - |
        for t in borrow-requests borrow-results return-requests return-results; do
          /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $$t --partitions 3 --replication-factor 1
        done
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic borrow-requests,borrow-results,return-requests,return-results
```

add 
```yaml
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
```

## Small example

A processor reads one message, does the work, and writes one answer. Quarkus creates the JSON
(de)serializers from the method signature.

```java
public record RenewRequest(String requestId, String isbn) { }
public record RenewResult(String requestId, String isbn, String status) { }

@ApplicationScoped
public class RenewProcessor {

    @Incoming("renew-requests")              // channel name -> mp.messaging.incoming.renew-requests.*
    @Outgoing("renew-results")               // channel name -> mp.messaging.outgoing.renew-results.*
    public Record<String, RenewResult> renew(RenewRequest request) {
        return Record.of(request.isbn(), new RenewResult(request.requestId(), request.isbn(), "RENEWED"));
    }
}
```

```properties
mp.messaging.incoming.renew-requests.connector=smallrye-kafka
mp.messaging.incoming.renew-requests.topic=renew-requests
mp.messaging.incoming.renew-requests.group.id=library-service-renewals
mp.messaging.outgoing.renew-results.connector=smallrye-kafka
mp.messaging.outgoing.renew-results.topic=renew-results
```

## Task


1. Introduce `BorrowProcessor` and  `ReturnProcessor`
2. Utilize `BorrowClient.java` for borrowing

### Test

There is no return client – send the request with the Kafka console producer.

```bash
docker compose run build
docker compose up -d library-service --wait
docker compose run --rm client 978-0134685991           # BORROWED

# Return it: one line "key|json" into return-requests
echo '978-0134685991|{"requestId":"r-1","isbn":"978-0134685991"}' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic return-requests \
  --property parse.key=true --property key.separator='|'

# Read the answers (stops after 5 s without new messages)
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
  --topic return-results --from-beginning --property print.key=true --timeout-ms 5000

docker compose run --rm client 978-0134685991           # BORROWED again
docker compose logs library-service | grep -i return
docker compose down -v 
```



### Questions

- Borrow and return now use **different topics**. A client sends "borrow" and right after it "return"
  for the same book. Is it guaranteed that the library handles them in this order? What would you change
  if the order matters?
- Why does `return-requests` get its own consumer group?
- What happens to a return request that is sent while `library-service` is stopped?


