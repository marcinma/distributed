# 05_Kafka – exercises

Each exercise folder has a `README.md` (goal, small example, task, test) and a `solution/` folder
with a complete project. Use Docker Compose as in `../kafka` (Java 25, Quarkus 3.33, Apache Kafka 4.1.1).

| Exercise | What you build for the library system | Starts from |
|----------|---------------------------------------|-------------|
| [ex1_return_over_kafka](ex1_return_over_kafka/README.md) | Topics `return-requests` → `return-results`, `ReturnProcessor` | `../kafka` |
| [ex2_dead_letter_queue](ex2_dead_letter_queue/README.md) | Input validation, poison messages, dead letter topics | ex1 |

Previous: `../04_Resilience`.
