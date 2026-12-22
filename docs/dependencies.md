# Dependency log

| Dependency | Version | Purpose |
|---|---|---|
| Python | 3.12 container | Application runtime |
| Apache Kafka | 3.9.1 | Event broker and KRaft controller |
| PostgreSQL | 16-alpine | Transactional relational sink |
| confluent-kafka | 2.8.0 | Producer, consumer, admin client |
| psycopg[binary] | 3.2.5 | PostgreSQL transactions and SQL |
| pandas | 2.2.3 | Independent reference aggregation |
| pytest | 8.3.5 | Unit-test runner in GitHub Actions |

Versions are pinned for the implementation; PostgreSQL's 16-alpine and python:3.12-slim tags track patch versions.
