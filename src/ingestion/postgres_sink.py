"""
PostgreSQL Sink — Kafka → PostgreSQL Writer
-------------------------------------------
Reads from bluesky-stream Kafka topic, applies hybrid sentiment analysis and
tech sub-category classification, then writes to postgres-airflow for Superset
dashboards.

Usage:
    source /Users/gopal/BDA_Proj/venv/bin/activate
    python3 big_data_analytics/src/ingestion/postgres_sink.py
"""

import json
import os
import sys
import signal
import logging
import time
from datetime import datetime

import psycopg2
from psycopg2.extras import execute_batch
from kafka import KafkaConsumer

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
KAFKA_BOOTSTRAP  = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092,localhost:9093,localhost:9094")
KAFKA_TOPIC      = os.getenv("KAFKA_TOPIC", "bluesky-stream")
KAFKA_GROUP_ID   = os.getenv("KAFKA_GROUP_ID", "postgres-sink-v1")

PG_HOST = os.getenv("PG_HOST",     "127.0.0.1")
PG_PORT = int(os.getenv("PG_PORT", "5434"))   # host port (5434 maps to container 5432)
PG_DB   = os.getenv("PG_DB",       "airflow")
PG_USER = os.getenv("PG_USER",     "airflow")
PG_PASS = os.getenv("PG_PASS",     "airflow")

BATCH_SIZE     = int(os.getenv("BATCH_SIZE", "50"))
FLUSH_INTERVAL = float(os.getenv("FLUSH_INTERVAL", "5.0"))  # seconds

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [pg-sink] %(levelname)s  %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Tech sub-category — imported from shared module
# ---------------------------------------------------------------------------
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "speed"))
from tech_classifier import classify_tech


# ---------------------------------------------------------------------------
# Lazy-load sentiment analyzer (same model as stream_processor)
# ---------------------------------------------------------------------------
_ANALYZER = None


def _get_analyzer():
    global _ANALYZER
    if _ANALYZER is None:
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "speed"))
        from sentiment_analyzer import TechSentimentAnalyzer
        logger.info("Loading TechSentimentAnalyzer (RoBERTa + slang)...")
        _ANALYZER = TechSentimentAnalyzer()
        logger.info("Analyzer ready.")
    return _ANALYZER


# ---------------------------------------------------------------------------
# PostgreSQL helpers
# ---------------------------------------------------------------------------
DDL = """
CREATE TABLE IF NOT EXISTS bluesky_sentiment (
    id                  SERIAL PRIMARY KEY,
    post_id             TEXT,
    did                 TEXT,
    text                TEXT,
    hashtags            TEXT[],
    primary_hashtag     TEXT,
    created_at          TIMESTAMPTZ,
    processed_at        TIMESTAMPTZ DEFAULT NOW(),
    sentiment_score     FLOAT,
    sentiment_category  TEXT,
    sentiment_confidence FLOAT,
    slang_boost         FLOAT,
    model_score         FLOAT,
    tech_category       TEXT,
    domain              TEXT DEFAULT 'technology'
);

CREATE INDEX IF NOT EXISTS idx_bsk_processed_at     ON bluesky_sentiment (processed_at);
CREATE INDEX IF NOT EXISTS idx_bsk_sentiment_cat    ON bluesky_sentiment (sentiment_category);
CREATE INDEX IF NOT EXISTS idx_bsk_tech_category    ON bluesky_sentiment (tech_category);
CREATE INDEX IF NOT EXISTS idx_bsk_primary_hashtag  ON bluesky_sentiment (primary_hashtag);
"""

INSERT_SQL = """
INSERT INTO bluesky_sentiment
    (post_id, did, text, hashtags, primary_hashtag, created_at,
     sentiment_score, sentiment_category, sentiment_confidence,
     slang_boost, model_score, tech_category)
VALUES
    (%(post_id)s, %(did)s, %(text)s, %(hashtags)s, %(primary_hashtag)s, %(created_at)s,
     %(sentiment_score)s, %(sentiment_category)s, %(sentiment_confidence)s,
     %(slang_boost)s, %(model_score)s, %(tech_category)s)
ON CONFLICT DO NOTHING;
"""


def connect_pg() -> psycopg2.extensions.connection:
    logger.info(f"Connecting to PostgreSQL at {PG_HOST}:{PG_PORT}/{PG_DB}...")
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASS,
        connect_timeout=10,
    )
    conn.autocommit = False
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()
    logger.info("✅ PostgreSQL connected, table bluesky_sentiment ready.")
    return conn


def flush_batch(conn, batch: list):
    """Flush batch to PG. Returns (conn, rows_written) — conn may be reconnected."""
    if not batch:
        return conn, 0
    try:
        if conn.closed:
            logger.warning("PG connection lost before flush, reconnecting...")
            conn = connect_pg()
        with conn.cursor() as cur:
            execute_batch(cur, INSERT_SQL, batch, page_size=100)
        conn.commit()
        return conn, len(batch)
    except Exception as e:
        logger.error(f"Batch flush failed: {e}")
        try:
            conn.rollback()
        except Exception:
            pass
        # Try to reconnect and retry once
        try:
            conn = connect_pg()
            with conn.cursor() as cur:
                execute_batch(cur, INSERT_SQL, batch, page_size=100)
            conn.commit()
            return conn, len(batch)
        except Exception as e2:
            logger.error(f"Retry flush also failed: {e2}")
            return conn, 0


# ---------------------------------------------------------------------------
# Main consumer loop
# ---------------------------------------------------------------------------
def main():
    logger.info("🚀 PostgreSQL Sink starting...")
    logger.info(f"   Kafka  : {KAFKA_BOOTSTRAP} → topic={KAFKA_TOPIC}")
    logger.info(f"   Postgres: {PG_HOST}:{PG_PORT}/{PG_DB}")

    # Graceful shutdown
    _running = [True]

    def _stop(sig, frame):
        logger.info("🛑 Shutdown signal received.")
        _running[0] = False

    signal.signal(signal.SIGINT,  _stop)
    signal.signal(signal.SIGTERM, _stop)

    # Load the heavy ML model FIRST (takes ~30s), then connect to PG so
    # the database connection is fresh and doesn't time out during model load.
    analyzer = _get_analyzer()
    conn = connect_pg()

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP.split(","),
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8", errors="replace")),
        consumer_timeout_ms=2000,
    )
    logger.info(f"✅ Kafka consumer connected, group={KAFKA_GROUP_ID}")

    batch: list = []
    last_flush = time.time()
    total_written = 0

    while _running[0]:
        try:
            for msg in consumer:
                if not _running[0]:
                    break
                try:
                    data = msg.value or {}
                    text = data.get("text") or ""
                    if not text.strip():
                        continue

                    result = analyzer.analyze(text)
                    category = classify_tech(text)

                    hashtags = data.get("hashtags") or []
                    primary  = hashtags[0] if hashtags else ""

                    try:
                        created_at = datetime.fromisoformat(
                            (data.get("created_at") or "").replace("Z", "+00:00")
                        )
                    except (ValueError, AttributeError):
                        created_at = datetime.utcnow()

                    batch.append({
                        "post_id":             data.get("id", ""),
                        "did":                 data.get("did", ""),
                        "text":                text[:2000],
                        "hashtags":            hashtags,
                        "primary_hashtag":     primary,
                        "created_at":          created_at,
                        "sentiment_score":     result["score"],
                        "sentiment_category":  result["label"],
                        "sentiment_confidence": result["confidence"],
                        "slang_boost":         result["slang_boost"],
                        "model_score":         result["model_score"],
                        "tech_category":       category,
                    })

                    now = time.time()
                    if len(batch) >= BATCH_SIZE or (now - last_flush) >= FLUSH_INTERVAL:
                        conn, n = flush_batch(conn, batch)
                        total_written += n
                        logger.info(
                            f"💾 Flushed {n} rows  |  total={total_written}  "
                            f"batch_size={len(batch)}"
                        )
                        batch.clear()
                        last_flush = now

                except Exception as e:
                    logger.warning(f"Message processing error: {e}")

        except Exception as e:
            if _running[0]:
                logger.error(f"Consumer loop error: {e} — reconnecting in 5s")
                time.sleep(5)

    # Final flush
    if batch:
        conn, n = flush_batch(conn, batch)
        total_written += n
        logger.info(f"💾 Final flush: {n} rows  |  total={total_written}")

    consumer.close()
    try:
        if not conn.closed:
            conn.close()
    except Exception:
        pass
    logger.info(f"👋 PostgreSQL sink stopped. Total rows written: {total_written}")


if __name__ == "__main__":
    main()
