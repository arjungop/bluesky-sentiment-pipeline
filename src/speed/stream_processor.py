from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, udf, window, avg, count, current_timestamp, 
    explode, to_timestamp, date_format, expr, lit, sum as _sum
)
from pyspark.sql.types import (
    StructType, StructField, StringType, ArrayType, 
    LongType, FloatType, IntegerType
)
import logging
import sys
import os

# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'kafka1:29092,kafka2:29092,kafka3:29092'
KAFKA_TOPIC = 'bluesky-stream'
HDFS_OUTPUT_PATH = 'hdfs://namenode:9000/user/bluesky/processed'
CHECKPOINT_LOCATION = 'hdfs://namenode:9000/user/bluesky/checkpoints'
DOMAIN = "technology"

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Hybrid Sentiment UDFs — uses TechSentimentAnalyzer (RoBERTa + 2024/25 slang)
# Broadcast-safe: each executor gets its own model instance via singleton
# ---------------------------------------------------------------------------
sys.path.insert(0, "/app/src/speed")  # path inside Spark container

_ANALYZER = None

def _get_analyzer():
    global _ANALYZER
    if _ANALYZER is None:
        from sentiment_analyzer import TechSentimentAnalyzer
        _ANALYZER = TechSentimentAnalyzer()
    return _ANALYZER

def sentiment_score(text: str) -> float:
    """Hybrid RoBERTa + slang-boost score, range [-1.0, 1.0]."""
    if not text:
        return 0.0
    try:
        return float(_get_analyzer().analyze(text)["score"])
    except Exception as e:
        logger.error(f"sentiment_score error: {e}")
        return 0.0

def sentiment_category(text: str) -> str:
    """Returns 'positive' | 'negative' | 'neutral'."""
    if not text:
        return "neutral"
    try:
        return _get_analyzer().analyze(text)["label"]
    except Exception as e:
        logger.error(f"sentiment_category error: {e}")
        return "neutral"

def sentiment_confidence(text: str) -> float:
    """Returns model confidence [0.0, 1.0]."""
    if not text:
        return 0.0
    try:
        return float(_get_analyzer().analyze(text)["confidence"])
    except Exception as e:
        return 0.0


# ---------------------------------------------------------------------------
# Tech Sub-Category Classifier — shared module
# ---------------------------------------------------------------------------
from tech_classifier import classify_tech as tech_category

def main():
    logger.info("🚀 Starting Bluesky Speed Layer (Real-Time Sentiment Analysis)...")
    
    spark = SparkSession.builder \
        .appName("BlueskySpeedLayer") \
        .config("spark.streaming.backpressure.enabled", "true") \
        .config("spark.sql.shuffle.partitions", "3") \
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_LOCATION) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.files.maxPartitionBytes", "134217728") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "67108864") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.streaming.kafka.consumer.cache.enabled", "false") \
        .config("spark.sql.streaming.stateStore.providerClass", "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    logger.info("✅ Spark Session created with optimizations enabled")
    logger.info("📊 Adaptive Query Execution (AQE): ENABLED")
    logger.info("⚡ Kryo Serialization: ENABLED")

    # Register UDFs (text → score, text → label, text → confidence, text → tech_category)
    sentiment_score_udf    = udf(sentiment_score,      FloatType())
    sentiment_category_udf = udf(sentiment_category,   StringType())
    sentiment_conf_udf     = udf(sentiment_confidence, FloatType())
    tech_category_udf      = udf(tech_category,        StringType())

    # Schema for Bluesky messages
    schema = StructType([
        StructField("did", StringType()),
        StructField("text", StringType()),
        StructField("hashtags", ArrayType(StringType())),
        StructField("id", StringType()),
        StructField("created_at", StringType()),
    ])

    logger.info(f"📡 Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    
    # Read from Kafka
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .option("failOnDataLoss", "false") \
        .option("maxOffsetsPerTrigger", "1000") \
        .load()

    logger.info("✅ Kafka stream connected")

    # Parse JSON
    parsed_df = df.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    # Add processing timestamp, hybrid RoBERTa+slang sentiment, confidence, and tech sub-category
    processed_df = parsed_df \
        .withColumn("processing_time",      current_timestamp()) \
        .withColumn("sentiment_score",      sentiment_score_udf(col("text"))) \
        .withColumn("sentiment_category",   sentiment_category_udf(col("text"))) \
        .withColumn("sentiment_confidence", sentiment_conf_udf(col("text"))) \
        .withColumn("tech_category",        tech_category_udf(col("text"))) \
        .withColumn("domain",               lit(DOMAIN))
    
    logger.info("✅ Stream processing pipeline configured")

    # Aggregation: 1-minute window, sliding every 10 seconds
    logger.info("📊 Setting up aggregations...")
    
    # Derive primary_hashtag from the hashtags array (first element)
    processed_df = processed_df \
        .withColumn("primary_hashtag", col("hashtags")[0])

    windowed_counts = processed_df \
        .withWatermark("processing_time", "2 minutes") \
        .groupBy(
            window(col("processing_time"), "1 minute", "10 seconds"),
            col("primary_hashtag")
        ) \
        .agg(
            count("id").alias("post_count"),
            avg("sentiment_score").alias("avg_sentiment"),
            _sum(expr("CASE WHEN sentiment_category = 'positive' THEN 1 ELSE 0 END")).alias("positive_count"),
            _sum(expr("CASE WHEN sentiment_category = 'negative' THEN 1 ELSE 0 END")).alias("negative_count"),
            _sum(expr("CASE WHEN sentiment_category = 'neutral' THEN 1 ELSE 0 END")).alias("neutral_count")
        ) \
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("primary_hashtag").alias("hashtag"),
            col("post_count"),
            col("avg_sentiment"),
            col("positive_count"),
            col("negative_count"),
            col("neutral_count")
        )

    # Output 1: Console for real-time monitoring
    logger.info("🖥️  Starting Console output stream...")
    console_query = windowed_counts.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", "false") \
        .option("numRows", "20") \
        .trigger(processingTime='10 seconds') \
        .queryName("console_output") \
        .start()

    # Output 2: HDFS for historical batch processing
    logger.info(f"💾 Starting HDFS output stream to {HDFS_OUTPUT_PATH}...")
    hdfs_query = processed_df \
        .withColumn("date", date_format(col("processing_time"), "yyyy-MM-dd")) \
        .withColumn("hour", date_format(col("processing_time"), "HH")) \
        .writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", HDFS_OUTPUT_PATH) \
        .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/hdfs") \
        .partitionBy("date", "hour") \
        .trigger(processingTime='30 seconds') \
        .queryName("hdfs_output") \
        .start()

    # Output 3: Aggregated metrics to HDFS for dashboards
    logger.info("📈 Starting metrics output stream...")
    metrics_query = windowed_counts.writeStream \
        .outputMode("append") \
        .format("parquet") \
        .option("path", f"{HDFS_OUTPUT_PATH}_metrics") \
        .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/metrics") \
        .trigger(processingTime='30 seconds') \
        .queryName("metrics_output") \
        .start()

    logger.info("""✅ All streaming queries started successfully!
    
    📊 Real-time Sentiment Analysis Pipeline Active:
    - Console Output: Real-time aggregations every 10 seconds
    - HDFS Raw Data: Partitioned by date/hour for batch processing
    - HDFS Metrics: Aggregated sentiment metrics for dashboards
    
    🎯 Monitoring:
    - Spark UI: http://localhost:8080
    - Prometheus: http://localhost:9090
    - Grafana: http://localhost:3000
    
    Press Ctrl+C to stop...
    """)

    # Wait for all queries
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("\n👋 Shutting down gracefully...")
    except Exception as e:
        logger.error(f"❌ Fatal error: {e}")
        raise
