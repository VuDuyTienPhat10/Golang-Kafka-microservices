# Kafka + Golang Microservices Demo

Demo project with a **producer** (HTTP API) and **consumer** (Kafka consumer) in Go, plus **Kafka** and **PostgreSQL**, all runnable with Docker Compose. Each service has its own database for a realistic microservices setup.

## Architecture

- **producer-service**: HTTP API that validates requests, publishes JSON messages to Kafka (key = `user_id`), and logs each published event to **producer_db** (`event_log` table).
- **consumer-service**: Consumer group that reads from Kafka, persists processed events to **consumer_db** (`processed_events` table), and simulates processing with graceful shutdown.
- **Kafka**: Single-node KRaft (no Zookeeper), internal network `kafka:9092`.
- **PostgreSQL**: One server with two databases—`producer_db` and `consumer_db`—created at first startup via `init-db/`.

## Repository structure

```
.
├── producer-service/
│   ├── main.go
│   ├── go.mod
│   └── Dockerfile
├── consumer-service/
│   ├── main.go
│   ├── go.mod
│   └── Dockerfile
├── init-db/
│   └── 01-create-databases.sh
├── docker-compose.yml
└── README.md
```

## Requirements

- Docker and Docker Compose
- (Optional) `curl` for testing the API

## Run everything

From the project root:

```bash
docker compose up --build
```

Wait until Postgres and Kafka are healthy, then producer and consumer start. You should see logs from Postgres, Kafka, producer, and consumer (including "producer database connected" and "consumer database connected").

## Test the flow

1. **Publish an event** (from the host):

   ```bash
   curl -X POST http://localhost:8080/publish \
     -H "Content-Type: application/json" \
     -d '{"user_id":"u123","event":"signup","ts":1700000000}'
   ```

   Expected response (status 200):

   ```json
   {"ok":true,"message":"","topic":"demo.events","key":"u123","partition":0,"offset":0}
   ```

2. **Watch consumer logs**  
   In the terminal where `docker compose up` is running, you should see the consumer log the received message (topic, partition, offset, key, payload) and then "processed".

3. **Inspect the databases** (optional):

   ```bash
   # Producer DB: event_log (published events)
   docker exec -it postgres psql -U app -d producer_db -c "SELECT * FROM event_log;"

   # Consumer DB: processed_events (consumed events)
   docker exec -it postgres psql -U app -d consumer_db -c "SELECT * FROM processed_events;"
   ```

4. **Publish more events** (optional):

   ```bash
   curl -X POST http://localhost:8080/publish -H "Content-Type: application/json" -d "{\"user_id\":\"u456\",\"event\":\"login\",\"ts\":1700000001}"
   ```

## Configuration (environment)

| Variable         | Service        | Default            | Description                    |
|------------------|----------------|--------------------|--------------------------------|
| `KAFKA_BROKERS`  | both           | `localhost:9092`   | Kafka bootstrap servers        |
| `KAFKA_TOPIC`    | both           | `demo.events`      | Topic name                     |
| `KAFKA_GROUP_ID` | consumer only  | `demo-consumer-group` | Consumer group ID           |
| `PORT`           | producer only  | `8080`             | HTTP server port               |
| `DATABASE_URL`   | both           | (see code)         | PostgreSQL DSN (producer_db / consumer_db in Compose) |

In Docker Compose, producer uses `producer_db` and consumer uses `consumer_db` on the same Postgres server.

## API (producer)

- **POST /publish**  
  Body (JSON): `{"user_id":"<string>","event":"<string>","ts":<unix_epoch>}`  
  - `user_id` and `event` required; `ts` optional (defaults to current time).  
  - Returns topic, key (`user_id`), partition, and offset on success.

- **GET /health**  
  Returns `200 OK` if the app and database are healthy; `503` if the DB is unreachable.

## Graceful shutdown (consumer)

The consumer handles `SIGINT` (Ctrl+C) and `SIGTERM`: it stops consuming, commits offsets, and exits. Use:

```bash
docker compose stop consumer-service
```

to see a clean shutdown in the logs.

## Stop the stack

```bash
docker compose down
```

## Tech stack

- **Go**: 1.22
- **Kafka client**: [IBM/sarama](https://github.com/IBM/sarama) (pure Go)
- **Kafka**: Apache Kafka (KRaft mode)
- **Database**: PostgreSQL 16 (pgx driver), one server with `producer_db` and `consumer_db`
- **Containers**: multi-stage Dockerfiles, Alpine for runtime

## Troubleshooting

- **Producer/consumer can’t connect to Kafka**  
  Ensure you’re running with Docker Compose and using `KAFKA_BROKERS=kafka:9092` (not `localhost`) inside the stack.

- **No consumer logs for a message**  
  Confirm the consumer container is running and that you’re publishing to the same topic (`demo.events`). Check consumer logs for rebalance or connection errors.

- **Topic not found**  
  Kafka auto-creates the topic on first publish. If you still see errors, wait a few seconds after Kafka is healthy and retry.

- **Database connection failed**  
  Ensure Postgres is healthy before producer/consumer start (Compose `depends_on` handles this). For local runs, use `DATABASE_URL` pointing at your Postgres (e.g. `postgres://app:secret@localhost:5432/producer_db?sslmode=disable`).
# Golang-Kafka-microservices
