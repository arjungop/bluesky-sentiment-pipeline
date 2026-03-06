# Bluesky Tech Sentiment Pipeline

A real-time Big Data pipeline that pulls posts from the **Bluesky social network**, filters them for tech content, runs AI sentiment analysis, stores everything in a data lake and a database, and visualises the results live in a Grafana dashboard.

In plain terms: every post someone writes on Bluesky about technology (AI, Python, cloud, etc.) gets picked up, scored for sentiment, and displayed in a live dashboard — all within a few seconds of posting.

---

## How It Works — End to End

```
Bluesky Firehose (WebSocket)
        │
        ▼
 bluesky_producer.py          ← Filters posts, keeps only English tech content
        │
        ▼
 Apache Kafka (3 brokers)     ← Message buffer / fault-tolerant queue
        │
        ├──────────────────────────────────────┐
        ▼                                      ▼
 Spark Structured Streaming            postgres_sink.py
 → HDFS (Parquet data lake)     → PostgreSQL (live serving DB)
        │                                      │
        ▼                                      ▼
 Airflow nightly batch ML          Grafana dashboard (live)
 (LDA topics, K-Means clusters)    Superset (ad-hoc SQL queries)
```

**Step 1 — Ingest:** `bluesky_producer.py` connects to the Bluesky WebSocket firehose and applies 5 filters (action type → language → tech keywords → text cleanup → JSON format). Only clean, English, tech-related posts pass through.

**Step 2 — Buffer:** Every filtered post lands in a Kafka topic (`bluesky-stream`). Kafka decouples producers from consumers so if anything downstream is slow or crashes, no posts are lost.

**Step 3a — Speed layer:** `postgres_sink.py` consumes from Kafka, runs hybrid sentiment analysis in real time, and bulk-inserts rows into PostgreSQL. This feeds the live Grafana dashboard with a lag of ~2 seconds.

**Step 3b — Batch layer:** Spark Structured Streaming reads from Kafka in micro-batches, enriches posts, and writes Parquet files to HDFS partitioned by `date=/hour=`. These files are the durable, permanent record.

**Step 4 — Serve:** Grafana queries PostgreSQL directly. Airflow runs nightly ML jobs over HDFS data (LDA topic models, K-Means user clusters).

---

## Architecture Pattern

The system follows a **Lambda Architecture** combined with the **Medallion pattern** (Bronze → Silver → Gold):

```
┌─────────────────────────┐
│   Bluesky Firehose      │  AT Protocol WebSocket
└───────────┬─────────────┘
            │
            ▼
┌─────────────────────────────────────────────────┐
│  bluesky_producer.py                            │
│  5-layer filter → Publishes to Kafka            │
└───────────┬─────────────────────────────────────┘
            │
            ▼
┌─────────────────────────────────────────────────┐
│  Apache Kafka (3 brokers, RF=3)                 │
│  Topic: bluesky-stream (3 partitions)           │
└────────┬──────────────────────┬─────────────────┘
         │                      │
         ▼                      ▼
┌────────────────────┐  ┌──────────────────────────┐
│  Spark Structured  │  │  postgres_sink.py        │
│  Streaming         │  │  Hybrid sentiment +      │
│  → HDFS (Silver)   │  │  bulk INSERT → PG (Gold) │
└────────────────────┘  └──────────────────────────┘
         │                      │
         ▼                      ▼
┌────────────────────┐  ┌──────────────────────────┐
│  Batch ML (LDA,    │  │  Superset Dashboards     │
│  K-Means) nightly  │  │  + Grafana Monitoring    │
└────────────────────┘  └──────────────────────────┘
```

**Bronze** = Kafka (raw JSON) · **Silver** = HDFS (Parquet) · **Gold** = PostgreSQL (serving)

---

## Project Structure

```
big_data_analytics/
├── docker-compose.yml              # 13-service Docker stack
├── requirements.txt                # Python dependencies
├── start_platform.sh               # One-command startup script
├── start_feed.sh                   # Start live Bluesky ingestion
├── start_fake_feed.sh              # Start mock data for testing
├── start_analytics.sh              # Start Spark streaming
│
├── src/
│   ├── ingestion/
│   │   ├── bluesky_producer.py     # WebSocket → Kafka producer
│   │   ├── postgres_sink.py        # Kafka → PostgreSQL consumer
│   │   ├── mock_producer.py        # Synthetic data generator
│   │   └── bluesky_live_view.py    # Terminal live-view utility
│   ├── speed/
│   │   ├── stream_processor.py     # Spark Structured Streaming job
│   │   ├── sentiment_analyzer.py   # 6-step hybrid sentiment engine
│   │   └── tech_classifier.py      # Tech sub-category classifier
│   └── batch/
│       ├── batch_ml_pipeline.py    # Spark MLlib (LDA + K-Means)
│       └── train_sentiment.py      # Fine-tune RoBERTa/BERTweet
│
├── models/
│   ├── bluesky-sentiment-bertweet/ # Base BERTweet model weights
│   └── bluesky-sentiment-finetuned/# Fine-tuned model weights
│
├── airflow/
│   ├── dags/
│   │   ├── bluesky_daily_batch.py  # Nightly ML batch DAG
│   │   └── bluesky_hourly_monitoring.py # Health check DAG
│   ├── logs/
│   └── plugins/
│
├── monitoring/
│   ├── prometheus.yml              # Prometheus scrape config
│   ├── prometheus_alerts.yml       # Alert rules
│   ├── grafana_dashboard.json      # Grafana dashboard config
│   └── provisioning/               # Auto-provisioning configs
│
├── superset/
│   └── superset_config.py          # Superset configuration
│
├── kafka/
│   └── kafka-dev/                  # Multi-broker Kafka compose configs
│
├── kubernetesConfigs/              # K8s manifests (HDFS + Spark)
│
├── tests/
│   ├── test_bluesky_producer.py
│   ├── test_stream_processor.py
│   ├── test_ingestion.py
│   └── test_integration.py
│
├── presentation/
│   └── presentation.tex            # LaTeX Beamer presentation
│
├── .github/
│   └── workflows/
│       ├── ci-cd.yml               # CI/CD pipeline
│       └── health-check.yml        # Scheduled health checks
│
└── .env.example                    # Environment variable template
```

## Tech Stack — What Each Piece Does

### Bluesky AT Protocol Firehose
The entry point. Bluesky is a decentralised social network that exposes a public WebSocket feed (the "firehose") of every post in real time. We connect to `jetstream2.us-east.bsky.network` and stream all posts as JSON events — no API key needed, completely open.

---

### Apache Kafka — Message Broker
**Why:** Kafka sits between the producer and all downstream consumers. It acts as a fault-tolerant, ordered queue. If Spark goes down for 30 minutes, Kafka retains all messages and Spark catches up when it restarts — no data is lost.

- **3 brokers** running in Docker for redundancy (replication factor = 3)
- **ZooKeeper** coordinates the brokers and manages leader election
- **Topic:** `bluesky-stream` with 3 partitions (allows 3 parallel consumers)

---

### Apache Spark — Stream Processing
**Why:** Spark handles the transformation of raw Kafka messages into structured, enriched Parquet files in HDFS. It runs in micro-batches (every few seconds), applies sentiment analysis at scale, and can handle millions of records without memory issues.

- **Spark Master** distributes tasks to **Spark Worker** nodes
- Uses `spark-sql-kafka` connector to read from Kafka
- Writes output to HDFS as Snappy-compressed Parquet files
- Nightly **batch ML jobs** run LDA (topic modelling) and K-Means (clustering) over historical HDFS data

---

### HDFS — Data Lake (Hadoop Distributed File System)
**Why:** HDFS is the permanent, durable store for everything. Data is written once as Parquet files partitioned by `date=YYYY-MM-DD/hour=HH`. Even if PostgreSQL gets deleted, all data can be restored from HDFS. It runs as a **NameNode** (metadata index) + **DataNode** (actual file storage) inside Docker.

- Stores 1,100+ Parquet files as of now
- Survives Docker restarts via named Docker volumes
- Accessible at `http://localhost:9870` (HDFS NameNode web UI)

---

### PostgreSQL — Serving Database
**Why:** Grafana and Superset need fast SQL queries over recent data. HDFS/Parquet is great for bulk processing but slow for ad-hoc queries. PostgreSQL is the "Gold" layer — clean, indexed, ready for sub-second dashboard queries.

- Table: `bluesky_sentiment` with columns for text, score, category, hashtag, timestamps etc.
- `postgres_sink.py` inserts rows directly using `psycopg2` (Python PostgreSQL driver)
- Runs on port `5434` inside Docker

---

### Sentiment Analyzer — Hybrid AI Engine (`src/speed/sentiment_analyzer.py`)
**Why:** Standard off-the-shelf sentiment models trained on movie reviews or Twitter perform poorly on tech discourse ("this framework is blazing fast" ≠ negative, "null pointer exception" ≠ happy). So a custom 6-step hybrid was built:

| Step | What it does |
|------|-------------|
| **1. Idiom Matcher** | Instantly returns a score for known tech phrases (`"works out of the box"` → +0.8) |
| **2. Force Rules** | Overrides score for absolute phrases (`"blue screen of death"` → always -1.0) |
| **3. Sarcasm Checker** | Detects `/s` suffix and patterns like "wow, totally not broken" — inverts the final score |
| **4. Contrast Splitter** | Splits on "but/however/although" and weights the second clause more heavily |
| **5. Slang Dictionary** | 130+ tech slang terms with hand-tuned scores (`"banger"` = +0.9, `"skill issue"` = -0.7) |
| **6. BERTweet Transformer** | Fine-tuned RoBERTa/BERTweet model runs inference |

**Final score** = `(BERTweet × 0.55) + (slang modifier × 0.45)`, then inverted if sarcasm was flagged.

---

### Apache Airflow — Workflow Orchestrator
**Why:** Some jobs need to run on a schedule (nightly ML, hourly health checks). Airflow is a DAG-based scheduler — you define tasks and their dependencies as Python code and Airflow handles timing, retries, and alerting.

- **`bluesky_hourly_monitoring`** DAG — checks Kafka lag, Spark health, PostgreSQL row count every hour
- **`bluesky_daily_batch`** DAG — triggers Spark MLlib jobs, updates topic models, cleans old data
- Web UI at `http://localhost:8080`

---

### Prometheus + Grafana — Monitoring & Dashboards
**Prometheus:** Scrapes metrics (CPU, memory, Kafka lag, container health) from all services every 15 seconds and stores them as time-series data.

**Grafana:** Queries both Prometheus (for infra metrics) and PostgreSQL (for sentiment data) to build live dashboards. The `bluesky_dashboard.json` file in `monitoring/provisioning/dashboards/` is auto-loaded into Grafana on startup.

- Dashboard at `http://localhost:3000` (admin / admin)
- Auto-refreshes every 30 seconds
- 48 panels across 10 sections

---

### Apache Superset — BI / Ad-hoc Queries
**Why:** Grafana is great for time-series monitoring but awkward for free-form SQL exploration. Superset lets you write any SQL query against PostgreSQL and build charts interactively, without editing JSON config files.

- Accessible at `http://localhost:8088`
- Connects to the same PostgreSQL database as Grafana

---

### HuggingFace Transformers + PyTorch — AI Framework
The underlying ML framework. `transformers` provides the pre-trained BERTweet model architecture and tokeniser. `torch` runs the actual tensor computations for inference. The model was fine-tuned on tech-domain Bluesky posts stored in HDFS.

- Base model: `vinai/bertweet-base`
- Fine-tuned version stored in `models/bluesky-sentiment-finetuned/`
- Inference runs on CPU inside the Python process (no GPU required)

---

### Docker Compose — Container Orchestration
All 13 services run as Docker containers defined in `docker-compose.yml`. Docker ensures every service has its dependencies isolated, uses named volumes for data persistence, and can be started with a single command.

| Container | Purpose |
|-----------|---------|
| `zookeeper` | Kafka cluster coordination |
| `kafka1/2/3` | Message broker nodes |
| `namenode` | HDFS metadata server |
| `datanode` | HDFS file storage |
| `spark-master` | Spark cluster manager |
| `spark-worker` | Spark task executor |
| `postgres-airflow` | PostgreSQL (data + Airflow backend) |
| `airflow-webserver` | Airflow UI |
| `airflow-scheduler` | Airflow DAG scheduler |
| `grafana` | Dashboard server |
| `prometheus` | Metrics collector |

---

## Quick Start

### Prerequisites
- Docker Desktop (8 GB+ RAM allocated)
- Python 3.11+

```bash
# 1. Clone
git clone https://github.com/arjungop/bluesky-sentiment-pipeline.git
cd bluesky-sentiment-pipeline

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Start all 13 Docker services
docker compose up -d

# 4. Start live Bluesky ingestion (real data)
source venv/bin/activate
python src/ingestion/bluesky_producer.py &
python src/ingestion/postgres_sink.py &

# 5. Start Spark streaming
docker exec -u 0 spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --master spark://spark-master:7077 \
  --py-files /app/src/speed/sentiment_analyzer.py,/app/src/speed/tech_classifier.py \
  /app/src/speed/stream_processor.py
```

### Service URLs

| Service | URL | Credentials |
|---------|-----|-------------|
| Grafana | http://localhost:3000 | admin / admin |
| Superset | http://localhost:8088 | admin / admin |
| Airflow | http://localhost:8080 | airflow / airflow |
| Spark UI | http://localhost:8081 | — |
| Prometheus | http://localhost:9090 | — |
| HDFS NameNode | http://localhost:9870 | — |

---

## Data Flow Summary

```
Bluesky post → Kafka (raw JSON)           [Bronze]
             → HDFS Parquet files         [Silver]
             → PostgreSQL (enriched rows) [Gold]
             → Grafana (live dashboard)   [Serving]
```

Every row in PostgreSQL contains: `post text`, `sentiment_score` (−1 to +1), `sentiment_category` (positive/neutral/negative), `sentiment_confidence`, `tech_category`, `primary_hashtag`, `slang_boost`, `pipeline_latency_ms`, `processed_at`, `created_at`.

---

## Testing

```bash
cd big_data_analytics
source venv/bin/activate
python tests/run_tests.py
```

Individual test files cover: producer filtering logic, sentiment scoring, Kafka integration, and end-to-end pipeline flow.

---

## Project Context

Built as a Big Data Analytics course project. Demonstrates a complete Lambda Architecture implementation using industry-standard open-source tools — from raw social media ingestion through to live AI-powered dashboards.
