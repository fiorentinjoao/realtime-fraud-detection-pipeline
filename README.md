# Real-Time Fraud Detection Pipeline

Streaming pipeline that simulates financial transactions and detects fraud patterns in real time using Kafka and Spark Structured Streaming.

## Architecture

```
┌──────────────┐     ┌───────────────┐     ┌─────────────────────┐     ┌────────────┐
│   Producer   │────▶│     Kafka     │────▶│  Spark Structured   │────▶│ PostgreSQL │
│  (Python +   │     │  (topic:      │     │     Streaming       │     │            │
│   Faker)     │     │ transactions) │     │  + Fraud Rules      │     │ transactions│
└──────────────┘     └───────────────┘     └─────────────────────┘     │ fraud_alerts│
                                                                         └────────────┘
```

## Fraud Detection Rules

| Rule | Description | Risk Score |
|------|-------------|-----------|
| HIGH_AMOUNT | Transaction > $2,000 | +40 |
| HIGH_RISK_COUNTRY | From NG, RU, CN, VE, KP, IR | +30 |
| HIGH_VELOCITY | > 10 transactions in 1 minute | +25 |
| LARGE_INTERNATIONAL | > $500 + international | +20 |
| UNUSUAL_STREAMING | Streaming merchant > $100 | +10 |

## Stack

| Component | Technology |
|-----------|-----------|
| Event generation | Python + Faker |
| Message broker | Apache Kafka 7.5 |
| Stream processing | Spark Structured Streaming 3.5 |
| Sink | PostgreSQL 15 |
| Monitoring | Kafka UI |
| Infra | Docker Compose |

## Prerequisites

- Docker & Docker Compose
- At least 4GB RAM available

## Getting Started

### 1. Clone

```bash
git clone https://github.com/your-username/realtime-fraud-detection-pipeline
cd realtime-fraud-detection-pipeline
cp .env.example .env
```

### 2. Start the stack

```bash
docker compose up -d
```

Services:
- Kafka UI: http://localhost:8080
- Spark Master UI: http://localhost:8081
- PostgreSQL: localhost:5432 (fraud/fraud123)

### 3. Submit the Spark job

```bash
docker exec -it <spark-master-container> spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.0 \
  /opt/bitnami/spark/streaming/fraud_detector.py
```

### 4. Monitor

```bash
# Watch fraud alerts in real time
docker exec -it <postgres-container> psql -U fraud fraud_detection \
  -c "SELECT fraud_rule, count(*), avg(risk_score) FROM fraud_alerts GROUP BY fraud_rule;"
```

## Project Structure

```
├── producer/
│   ├── producer.py       # Transaction generator
│   ├── schemas.py        # Pydantic models
│   └── Dockerfile
├── streaming/
│   ├── fraud_detector.py # Spark Structured Streaming job
│   └── rules.py          # Fraud detection rules (SQL expressions)
└── sink/
    └── init.sql          # PostgreSQL schema + views
```

## Database Views

- `v_fraud_summary`: aggregated alerts by rule type
- `v_high_risk_users`: users with 3+ fraud alerts
