# cdc-streaming-pipeline

`cdc-streaming-pipeline` is a Java 17, Spring Boot, Maven multi-module project that demonstrates a full log-based Change Data Capture flow:

- MySQL writes are captured from the binlog
- row events are published to Kafka topics named `db.table`
- a downstream consumer applies those events into PostgreSQL

The project is intentionally compact, but it models the core mechanics behind real event-driven data pipelines: log-based capture, event transport, ordering, replay, idempotent sink application, and operational tradeoffs.

## Why This Project Matters

Polling a database for changes is simple, but it adds load, increases latency, and struggles to preserve exact change history. CDC is useful because it turns database mutations into an ordered event stream that downstream systems can react to in near real time.

This project shows that pattern end to end:

- MySQL remains the system of record
- Kafka decouples change capture from downstream consumers
- PostgreSQL becomes a replicated read model updated asynchronously

That makes the project a strong backend and data-engineering portfolio piece because it demonstrates practical system design, not just CRUD APIs.

## Tech Stack

- Java 17
- Spring Boot 3
- Apache Kafka
- MySQL binlog connector (`mysql-binlog-connector-java`)
- PostgreSQL
- Docker Compose
- Maven multi-module

## Architecture

```mermaid
flowchart LR
    A["MySQL<br/>row-based binlog"] --> B["producer-service<br/>binlog reader"]
    B --> C["Kafka<br/>topics: db.table"]
    C --> D["consumer-service<br/>PostgreSQL applier"]
    D --> E["PostgreSQL<br/>replicated tables"]
```

## Repository Structure

```text
cdc-streaming-pipeline
├── producer-service
├── consumer-service
├── docker
│   └── mysql
│       └── init
├── docker-compose.yml
└── README.md
```

- `producer-service`: reads MySQL binlog row events and publishes CDC messages to Kafka
- `consumer-service`: reads CDC messages from Kafka and applies them to PostgreSQL
- `docker/mysql/init/01-bootstrap.sql`: creates the replication user, demo schema, and seed data
- `docker-compose.yml`: starts the full local stack

## CDC Workflow

1. An application writes to MySQL.
2. MySQL records committed row changes in the binary log.
3. `producer-service` streams the binlog using `mysql-binlog-connector-java`.
4. For each row event, it resolves table metadata from `information_schema`.
5. The producer converts the row change into a JSON CDC envelope with `before` and `after` values.
6. The event is published to Kafka topic `db.table`, for example `inventory.customers`.
7. `consumer-service` reads the event and applies it to PostgreSQL by creating or updating the target schema and table on demand.

## Binlog Parsing Strategy

The producer listens to MySQL row-based events:

- `WRITE_ROWS` becomes `INSERT`
- `UPDATE_ROWS` becomes `UPDATE`
- `DELETE_ROWS` becomes `DELETE`

The producer also tracks `TABLE_MAP` events so it can translate raw column positions into real column names. Table metadata is cached and reloaded if the row image shape changes, which keeps the pipeline resilient to basic schema evolution such as adding columns.

MySQL is configured with the binlog settings required for meaningful CDC:

- `log-bin=mysql-bin`
- `binlog-format=ROW`
- `binlog-row-image=FULL`

`FULL` row images are important because they provide:

- complete `before` images for deletes
- complete `before` and `after` images for updates

## Kafka Topic Strategy

The topic strategy is intentionally simple and explainable:

- topic name = `database.table`
- example = `inventory.customers`

Why this is useful:

- topics are easy to discover and inspect
- each source table has a clear event stream
- consumers can subscribe by regex without hardcoding table names

Kafka record keys are built from primary-key columns when available. For example, a row in `customers` keyed by `id` produces a Kafka key like `id=5`. That keeps events for the same entity on the same partition and makes ordering behavior easier to reason about.

If a table has no primary key, the project falls back to a synthetic key derived from the table name, event type, and timestamp. That is acceptable for a compact demo, but it is not a substitute for good source table design.

## PostgreSQL Apply Strategy

The consumer mirrors MySQL tables into PostgreSQL with a lightweight apply model:

- PostgreSQL schema name = MySQL database name
- PostgreSQL table name = MySQL table name
- tables are created on first event
- new columns are added lazily when new fields appear
- replicated values are stored as `TEXT`

Why `TEXT` everywhere?

- it keeps the sink generic
- it avoids hardcoding MySQL-to-PostgreSQL type mapping logic
- it makes the demo easy to run against arbitrary tables

That tradeoff is intentional. It improves flexibility and keeps the code focused on CDC mechanics, at the cost of type fidelity in the sink.

Apply behavior:

- `INSERT`: `INSERT ... ON CONFLICT` when a primary key exists
- `UPDATE`: upsert by primary key when possible
- `DELETE`: delete by primary key when possible

If a table has no primary key, updates and deletes fall back to matching the row by its `before` image. That works for a demo but is weaker than a true primary-key-based replication strategy.

## Ordering Guarantees And Limitations

This project preserves ordering in a way that is realistic and easy to explain:

1. The binlog reader is single-threaded, so MySQL row events are read in commit order.
2. Kafka preserves order within a partition.
3. Docker Compose sets Kafka's default topic partition count to `1`, so each table topic has total order locally.

Important limitations:

- ordering is preserved per topic partition, not globally across all topics
- if you increase partitions later, order remains stable only per partition and per key
- cross-table ordering is not guaranteed once changes are split into separate topics

## Failure Handling, Retry, And Idempotency

The project includes lightweight but meaningful operational behavior:

- the producer reconnects to MySQL if the binlog stream drops
- Kafka producer settings use `acks=all` and idempotence for safer delivery
- the consumer disables auto-commit and commits offsets after successful record processing
- primary-key-based upserts make repeated insert and update delivery effectively idempotent at the sink

What this means in practice:

- consumer restarts resume from Kafka committed offsets
- replaying a previously seen `INSERT` or `UPDATE` usually converges cleanly when a primary key exists
- deletes are also repeatable when the same primary key is targeted

Current limitations to understand honestly:

- this project does not persist MySQL binlog offsets independently; it starts from the current binlog position unless `MYSQL_BINLOG_FILENAME` and `MYSQL_BINLOG_POSITION` are provided
- there is no dead-letter queue
- there is no exactly-once guarantee end to end
- there is no DDL event capture beyond basic column refresh during row processing

That is deliberate. The project is strong as a focused personal build, not a replacement for Debezium or Kafka Connect.

## Local Run Instructions

### Prerequisites

- Docker Desktop or Docker Engine with Compose
- Java 17
- Maven 3.9+

Note: the Compose file pins MySQL to `linux/amd64` for predictable local behavior on Apple Silicon and Intel machines.

### Fastest Path: Run Everything In Docker

```bash
docker compose up --build -d
docker compose logs -f producer-service consumer-service
```

Services exposed locally:

- Zookeeper: `localhost:2181`
- Kafka: `localhost:9092`
- MySQL: `localhost:3306`
- PostgreSQL: `localhost:5432`

The application containers use Kafka internally at `kafka:29092`, while developer tools on the host should use `localhost:9092`.

To stop the stack:

```bash
docker compose down
```

To reset the demo data and re-run the MySQL init script:

```bash
docker compose down -v
```

### Run Infrastructure In Docker, Services Locally

If you want to run the Spring Boot services from your IDE or terminal:

```bash
docker compose up -d zookeeper kafka mysql postgres
mvn clean package
mvn -pl producer-service spring-boot:run
mvn -pl consumer-service spring-boot:run
```

## Configuration Defaults

The main environment variables are:

| Variable | Default | Used By | Purpose |
| --- | --- | --- | --- |
| `MYSQL_HOST` | `localhost` | producer | MySQL host for JDBC metadata access and binlog streaming |
| `MYSQL_PORT` | `3306` | producer | MySQL port |
| `MYSQL_DATABASE` | `inventory` | producer | Optional database filter and demo schema name |
| `MYSQL_USERNAME` | `cdc_user` | producer | MySQL replication user |
| `MYSQL_PASSWORD` | `cdc_password` | producer | MySQL replication user password |
| `MYSQL_SERVER_ID` | `5401` | producer | MySQL replication client server id |
| `MYSQL_BINLOG_FILENAME` | empty | producer | Optional explicit binlog filename to start from |
| `MYSQL_BINLOG_POSITION` | `4` | producer | Optional explicit binlog position to start from |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | both | Kafka bootstrap address |
| `KAFKA_CONSUMER_GROUP` | `postgres-replicator` | consumer | Kafka consumer group |
| `CDC_TOPIC_PATTERN` | `[^.]+[.][^.]+` | consumer | Regex for source topics to replicate |
| `POSTGRES_HOST` | `localhost` | consumer | PostgreSQL host |
| `POSTGRES_PORT` | `5432` | consumer | PostgreSQL port |
| `POSTGRES_DB` | `warehouse` | consumer | PostgreSQL target database |
| `POSTGRES_USER` | `postgres` | consumer | PostgreSQL user |
| `POSTGRES_PASSWORD` | `postgres` | consumer | PostgreSQL password |

## Example End-To-End Flow

On a fresh `docker compose up --build -d`, the producer starts at the current MySQL binlog position by default. That means the bootstrap seed rows created during MySQL initialization are not backfilled automatically; the example below shows only changes written after the producer is already connected.

### 1. Write To MySQL

```sql
USE inventory;

INSERT INTO customers (id, email, full_name, status)
VALUES (10, 'diana@example.com', 'Diana Prince', 'ACTIVE');

UPDATE customers
SET email = 'diana.prince@example.com',
    status = 'PENDING'
WHERE id = 10;

DELETE FROM customers
WHERE id = 10;
```

### 2. Observe The Kafka Events

```bash
docker exec cdc-kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic inventory.customers \
  --from-beginning \
  --max-messages 3 \
  --property print.key=true \
  --property key.separator=' | '
```

Sample output:

```text
id=10 | {"eventType":"INSERT","databaseName":"inventory","tableName":"customers","timestamp":"2026-03-17T03:00:31Z","primaryKeyColumns":["id"],"after":{"id":10,"email":"diana@example.com","full_name":"Diana Prince","status":"ACTIVE","updated_at":"2026-03-17T03:00:31Z"}}
id=10 | {"eventType":"UPDATE","databaseName":"inventory","tableName":"customers","timestamp":"2026-03-17T03:00:31Z","primaryKeyColumns":["id"],"before":{"id":10,"email":"diana@example.com","full_name":"Diana Prince","status":"ACTIVE","updated_at":"2026-03-17T03:00:31Z"},"after":{"id":10,"email":"diana.prince@example.com","full_name":"Diana Prince","status":"PENDING","updated_at":"2026-03-17T03:00:31Z"}}
id=10 | {"eventType":"DELETE","databaseName":"inventory","tableName":"customers","timestamp":"2026-03-17T03:00:31Z","primaryKeyColumns":["id"],"before":{"id":10,"email":"diana.prince@example.com","full_name":"Diana Prince","status":"PENDING","updated_at":"2026-03-17T03:00:31Z"}}
```

### 3. Verify The PostgreSQL Replica

```bash
docker exec cdc-postgres psql -U postgres -d warehouse -c "TABLE inventory.customers;"
```

Example result after the delete above:

```text
 id | email | full_name | status | updated_at
----+-------+-----------+--------+------------
(0 rows)
```

## Example Event Payload

```json
{
  "eventType": "UPDATE",
  "databaseName": "inventory",
  "tableName": "customers",
  "timestamp": "2026-03-17T03:00:31Z",
  "primaryKeyColumns": ["id"],
  "before": {
    "id": 10,
    "email": "diana@example.com",
    "full_name": "Diana Prince",
    "status": "ACTIVE",
    "updated_at": "2026-03-17T03:00:31Z"
  },
  "after": {
    "id": 10,
    "email": "diana.prince@example.com",
    "full_name": "Diana Prince",
    "status": "PENDING",
    "updated_at": "2026-03-17T03:00:31Z"
  }
}
```

## Key Technical Tradeoffs

- **Manual binlog reader vs. Debezium**
  This project shows the mechanics clearly in application code, but it does not provide the operational maturity of Debezium.
- **Topic-per-table strategy**
  Easy to reason about and demo, but large schemas would create many topics in a bigger system.
- **Dynamic PostgreSQL schema creation**
  Great for flexibility and quick demos, but less controlled than explicit migrations.
- **All sink columns stored as `TEXT`**
  Keeps the sink generic, but loses native PostgreSQL typing and constraints.
- **No persistent source offset store**
  Simpler architecture, but not sufficient for hardened production recovery.

## What I Would Improve In A Production Version

- persist MySQL binlog checkpoints externally instead of relying on the current connection start point
- capture schema changes explicitly and apply typed mappings in PostgreSQL
- add a dead-letter queue for poison messages
- add metrics, tracing, and health endpoints
- introduce integration tests with Testcontainers
- support parallelism intentionally with a partitioning strategy that still preserves entity-level ordering
- consider Avro or Protobuf plus schema management for stronger contract evolution

## Interview-Ready Talking Points

If you discuss this project in an interview, the strongest themes are:

- **Why CDC is useful**: low-latency propagation of source-of-truth changes without polling
- **Why Kafka sits in the middle**: decoupling, buffering, replay, and independent downstream consumers
- **How ordering is handled**: single-threaded binlog reader plus Kafka ordering within a partition
- **How the sink works**: create schema and table on demand, add columns lazily, upsert by primary key
- **What the limitations are**: no exactly-once end to end, no typed schema evolution, no independent source offset persistence
- **What the next production step would be**: durable source checkpoints, better schemas, observability, and stronger failure isolation

## Build And Validation

Compile the project:

```bash
mvn clean package
```

Validate the Compose file:

```bash
docker compose config
```
