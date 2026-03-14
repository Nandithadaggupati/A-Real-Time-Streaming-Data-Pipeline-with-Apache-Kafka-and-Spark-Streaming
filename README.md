# Real-Time Streaming Data Pipeline

This project demonstrates a real-time data ingestion and processing pipeline using Apache Kafka, Apache Spark (Structured Streaming), and PostgreSQL. It simulates processing high-velocity user activity events from a web application, performing windowed aggregations and stateful transformations, and distributing the results to a relational database, a data lake, and an enriched Kafka channel.

## Architecture Overview

1. **Data Source (Producer)**: A Python script (`producer.py`) simulates live user activity (clicks, page views, session starts/ends) and publishes JSON events to a Kafka topic named `user_activity`. The producer is designed to occasionally emit "late data" to demonstrate watermarking capabilities.
2. **Ingestion & Buffering (Kafka)**: A Confluent Kafka broker and Zookeeper process the incoming message streams natively and durably.
3. **Data Processing (Spark Structured Streaming)**: A containerized PySpark application consumes from Kafka and applies:
    - **Watermarking** to gracefully handle late-arriving records (up to 2 minutes late).
    - **Tumbling Windows**: 1-minute aggregation for page view counts.
    - **Sliding Windows**: 5-minute windows sliding every 1 minute to approximate distinct active users.
    - **Stateful Processing**: Groups activity by session and determines user session durations based on a 15-minute inactivity timeout.
4. **Data Sinks**:
    - **Database (PostgreSQL)**: Receives idempotent updates (UPSERTs) for live dashboarding and ad-hoc SQL metrics via the `foreachBatch` sink.
    - **Data Lake (Parquet)**: Raw, schema-validated events are dumped to a local directory partitioned by date, suitable for historical batch analytics.
    - **Message Bus (Kafka)**: Enriched events (containing a `processing_time` attribute) are emitted back into a new Kafka topic `enriched_activity` for downstream microservices.

## Project Structure
```text
.
├── .env.example              # Example environment variables
├── .env                      # Environment variables for Docker Compose
├── docker-compose.yml        # Infrastructure definitions
├── init-db.sql               # PostgreSQL schema migrations
├── producer.py               # Kafka data generator
├── requirements.txt          # Requirements for local python scripts
└── spark/                    # Spark Application Context
    ├── Dockerfile            # Custom Spark container using bitnami base
    ├── requirements.txt      # PySpark extra dependencies (psycopg2, pandas)
    └── app/
        └── main.py           # Core Spark Structured Streaming logic
```

## Quick Start

### 1. Pre-Requisites
- Docker and Docker Compose installed.
- Python 3.8+ (for running the producer script locally).

### 2. Startup Infrastructure
First, clone the repository and define your environment configuration:
```bash
cp .env.example .env
```
Use `docker-compose` to spin up Zookeeper, Kafka, PostgreSQL, and the Spark streaming application:
```bash
docker-compose up --build -d
```
All containers should become healthy within a minute or two. You can verify the health status by running:
```bash
docker-compose ps
```

### 3. Generate Data
In a separate terminal, install the dependencies for the producer and start generating user activity:
```bash
pip install -r requirements.txt
python producer.py
```
This script will produce continuous records simulating users navigating a website.

### 4. Verify Outputs

#### PostgreSQL Live Metrics
You can query the streaming aggregations as they are populated in real-time.
```bash
docker exec -it db psql -U user -d stream_data

# See page view counts (tumbling window)
SELECT * FROM page_view_counts ORDER BY window_start DESC LIMIT 10;

# See distinct active users (sliding window)
SELECT * FROM active_users ORDER BY window_start DESC LIMIT 10;

# See processed user sessions
SELECT * FROM user_sessions LIMIT 10;
```

#### Data Lake Parquet Dumps
Events are archived periodically into a local `./data/lake` folder partitioned by `event_date`.
```bash
ls -la data/lake/
```

#### Enriched Kafka Topic
To verify the structured output flowing back to Kafka:
```bash
docker exec -it kafka /usr/bin/kafka-console-consumer \
    --bootstrap-server kafka:9092 \
    --topic enriched_activity \
    --from-beginning
```

## Production Considerations
- **Schema Registry**: While this project uses inline JSON schema validation, a production deployment should incorporate Confluent Schema Registry (using Avro or Protobuf) to guarantee schema enforcement and evolution.
- **Spark Cluster Setup**: This demo uses a standalone Local Spark Context. In production, this would be submitted to a YARN, Mesos, or Kubernetes cluster where state should be checkpointed to HDFS/S3.
- **DLQ**: Bad records are not currently redirected to a Dead Letter Queue but typically should be in production environments.
