# IoT Streaming Pipeline

**Author:** Narmin Rahimova  
**Student ID:** M2026200601  
**Individual project:** Data Engineering P2

A reproducible event-time pipeline using Python, Apache Kafka (KRaft), and PostgreSQL. It simulates five temperature sensors, deliberately introduces late and malformed events, aggregates valid readings per sensor, and stores dead letters and too-late events separately.

## Quick start

Requirements: Docker with Compose, Python 3.12+ (only needed for local helper scripts), and Git.

From the repository root, initialize the local secret once (skip if you already have a working .env):

```sh
python scripts/setup\\\\\\\_env.py
```

Start the complete pipeline:

```sh
docker compose up --build
```

Kafka and PostgreSQL start first, then the consumer creates the topic and database tables. The producer waits for the consumer healthcheck, generates the replay file, and sends all messages. The producer exits normally after delivery; the consumer remains running. Ctrl+C stops the attached services without deleting named volumes. Producer and verifier are finite jobs, so successful exit status is their readiness/completion signal; long-running services have healthchecks.

To check the results in another terminal:

```sh
docker compose run --rm verifier
```

The verifier waits for processing to finish, independently calculates the expected per-window results with Pandas, then compares counts, means, and exception IDs with PostgreSQL. Exit status 0 means the comparison passed.

Inspect the tables:

```sh
docker compose exec -T postgres psql -U iot\\\\\\\_user -d iot\\\\\\\_db -c "SELECT sensor\\\\\\\_id, window\\\\\\\_start, event\\\\\\\_count, average\\\\\\\_temperature FROM window\\\\\\\_aggregates ORDER BY sensor\\\\\\\_id, window\\\\\\\_start LIMIT 10;"
docker compose exec -T postgres psql -U iot\\\\\\\_user -d iot\\\\\\\_db -c "SELECT (SELECT SUM(event\\\\\\\_count) FROM window\\\\\\\_aggregates) AS accepted, (SELECT COUNT(\\\\\\\*) FROM late\\\\\\\_events) AS late, (SELECT COUNT(\\\\\\\*) FROM dead\\\\\\\_letters) AS invalid;"
```

The replay file is persisted in the named replay volume. Optionally export it to the local data directory:

```sh
docker compose cp producer:/app/data/replay.jsonl data/replay.jsonl
```

Stop services without deleting data: `docker compose down`. For a genuinely new experiment, use another Compose project name, for example `docker compose -p iot-new up --build`; do not mix distinct seed/rate experiments in one database because replay IDs are scoped to a seed and sequence. Never remove volumes containing data you want to keep.

## Architecture

```mermaid
flowchart TD
  A\\\\\\\[Seeded sensor simulator] --> B\\\\\\\[Replay JSONL]
  B --> C\\\\\\\[Python producer]
  C --> D\\\\\\\[Kafka sensor-events / 3 partitions]
  D --> E\\\\\\\[Python consumer]
  E --> F{Valid event?}
  F -->|No| G\\\\\\\[dead\\\\\\\_letters]
  F -->|Yes| H{Window closed?}
  H -->|Yes| I\\\\\\\[late\\\\\\\_events]
  H -->|No| J\\\\\\\[window\\\\\\\_aggregates]
  G --> K\\\\\\\[Atomic PostgreSQL transaction]
  I --> K
  J --> K
  K --> L\\\\\\\[Kafka offset commit]
  B --> M\\\\\\\[Pandas reference]
  K --> M
```

## Event source and replay

Synthetic temperature events are generated at five-second event-time intervals for five sensors, for 240 ticks (1,200 events). A fixed UTC start instant and Python random seed ensure reproducibility for identical seed and rate settings.

|Field|Type|Meaning|
|-|-|-|
|event\_id|string|Unique seed/sequence ID within the experiment|
|event\_timestamp|ISO 8601 with timezone|Event time, not Kafka arrival time|
|sensor\_id|string|Entity and Kafka message key|
|temperature|number|Temperature in degrees Celsius|

Each line in the saved JSONL is a replay envelope: replay\_id, sequence, arrival\_seconds, key, and raw value. The producer sends the raw value and replay\_id header; malformed payloads remain malformed. Arrival order is sorted by arrival\_seconds then sequence. Default faults: 60 delayed readings (30 delayed 6 s, 30 delayed 240 s), 6 broken JSON payloads and 6 invalid temperature strings. A delay is injected into exactly 5% of the default records; only the beyond-allowance subset is classified as too late. The remaining malformed 1% is disjoint from the delayed sample.

Environment configuration (set in local .env or shell before starting):

|Name|Default|Purpose|
|-|-:|-|
|REPLAY\_SEED|42|Reproducible data and fault sampling|
|REPLAY\_SPEED|60|Event-time seconds per real second; 0 disables throttling|
|LATE\_RATE|0.05|Fraction of delayed messages|
|MALFORMED\_RATE|0.01|Fraction of invalid messages|
|POSTGRES\_PASSWORD|none|Local randomly generated secret|

To generate a replay without Docker: `python -m src.generate\\\\\\\_events --seed 42 --late-rate 0.05 --malformed-rate 0.01`. To replay an existing file in the configured broker network: `docker compose run --rm --no-deps producer python -m src.producer --file data/replay.jsonl --speed 0`.

## Partitioning and event time

Three partitions permit parallel consumer processing with modest broker overhead; the stable non-null sensor key maps all readings of a sensor to one partition. Kafka preserves the order of records appended to that partition, not chronological event timestamps. There is no ordering guarantee across partitions. With five sensors, hash distribution can be uneven (an earlier local run observed 0, 480 and 720 records). This is a learning deployment with one broker, replication factor one and one consumer instance.

The numeric part of M2026200601 is 2026200601; remainder modulo 3 = 1. Accordingly the tumbling window is **60 seconds**, and allowed lateness is **30 seconds**.

Per sensor, watermark = maximum previously accepted event time minus 30 s. A window covers its UTC start inclusive through its end exclusive. Its end at or before the watermark means it is closed. Accepted out-of-order readings update the original window; events for closed windows enter late\_events. Persisting the sensor maximum with aggregation state ensures unchanged decisions after restart. Results are incrementally materialized, including open windows; no separate final flush is needed.

## Validation and tables

Fields are required; IDs must be nonempty strings of at most 255 characters; the Kafka key must match sensor\_id; timestamp must be timezone aware and between years 2000 and 2100 UTC; temperature must be finite JSON numeric (not boolean or string), within the simulated sensor operating range -80 to 150 degrees Celsius. Invalid payloads are saved with the raw message and reason.

|Table|Primary key|Contents|
|-|-|-|
|processed\_events|event\_key|Persistent event identity and processing time|
|sensor\_watermarks|sensor\_id|Maximum processed event time per entity|
|window\_aggregates|sensor\_id, window\_start|Window end, count, exact numeric sum and generated mean|
|dead\_letters|event\_key|Key, raw invalid payload, validation reason|
|late\_events|event\_id|Event time, temperature, window start, watermark and raw payload|

The SQL migration is applied idempotently on consumer initialization.

## Safe delivery

Kafka offsets are manually committed only after the PostgreSQL transaction commits. Within that transaction a unique processed\_events insertion guards additive window upserts and all exception writes. If the consumer crashes between database commit and offset commit, replay finds the already-recorded identity and makes no additional change. Malformed events use the stable replay header; externally generated invalid messages without that header fall back to Kafka coordinates. Transport is at-least-once; the PostgreSQL effect is idempotent for stable identities. This is not an end-to-end exactly-once distributed transaction.

See [Design document](docs/design.md) for evidence with code paths and limitations.

## Tests and verification

```sh
pip install -r requirements.txt -r requirements-dev.txt
python -m pytest -q
```

CI runs tests on pull requests. Tests do not require a running Kafka broker or PostgreSQL. With the default seed, the independent reference expects 1,158 accepted readings, 30 too late, 12 invalid, 100 aggregation rows, and 1,200 unique processed event identities.

For automated crash/replay verification on your Docker host:

```sh
python scripts/run\\\\\\\_demo.py --mode crash
```

This uses a fresh random Compose project, deliberately kills the consumer after a database commit and before its Kafka commit (exit 99), restarts a normal consumer, compares all rows with the reference, replays all input events, waits for Kafka lag to reach zero, and verifies unchanged results again. A successful run writes docs/crash-result.json. It cleans up only its own temporary resources.

## Throughput measurement

An earlier Docker producer-only trial at speed 60 delivered 1,200 messages in 19.92 s (60.23 events/s reported). This was pacing-limited, not a maximum or an end-to-end benchmark.

To measure the complete sink without replay pacing, run:

```sh
python scripts/run\\\\\\\_demo.py --mode benchmark
```

This starts an isolated fresh pipeline, sends all 1,200 messages with REPLAY\_SPEED=0, waits for catch-up, verifies every window, and saves docs/benchmark-result.json. The reported rate is (unique persisted events - 1) divided by the difference between the earliest and latest processed-event insertion timestamps. It includes sequential event processing and intervening offset commits; it excludes startup, time before the first insertion and the final offset commit. A single consumer, per-event SQL transactions, synchronous Kafka offset commits, broker I/O, and Docker resource limits constrain this rate. It is a short synthetic benchmark, not a sustained production capacity estimate.

**### Experimental Results**



**The benchmark and crash recovery tests were successfully**

**completed on Docker Desktop.**



**| Metric | Result |**

**|---|---:|**

**| Producer throughput | 2023.94 events/sec |**

**| Sink throughput | 106.67 events/sec |**

**| Sink processing interval | 11.24 seconds |**

**| Total processed events | 1200 |**

**| Accepted events | 1158 |**

**| Late events | 30 |**

**| Dead letters | 12 |**

**| Aggregation windows | 100 |**

**| Window mismatches | 0 |**

**| Crash recovery | PASSED |**

**| Duplicate replay | PASSED |**



**Detailed reports:**

**- \[Benchmark results](docs/benchmark-result.json)**

**- \[Crash test results](docs/crash-result.json)**

## Engineering practices

Use feature branches, pull requests and conventional commits. Preserve the existing main history. Keep .env out of Git. An illustrative development breakdown is infrastructure, producer/replay, consumer/sink, verification/testing, and documentation. See [dependency log](docs/dependencies.md) and [design document](docs/design.md).





\## Final Experimental Results



\- Producer throughput: 2023.94 events/sec.

\- End-to-end sink throughput: 106.67 events/sec.

\- Sink processing interval: 11.239949 seconds.

\- Total unique events: 1200.

\- Accepted events: 1158.

\- Late events: 30.

\- Dead letters: 12.

\- Aggregation windows: 100.

\- Window mismatches: 0.

\- Crash and restart test: PASSED.

\- Duplicate replay verification: PASSED.



Detailed reports:

\- \[Benchmark results](docs/benchmark-result.json)

\- \[Crash test results](docs/crash-result.json)

