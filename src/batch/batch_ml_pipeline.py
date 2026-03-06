from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, lower, regexp_replace, size, when,
    explode, concat_ws, max as _max, min as _min, stddev, udf,
    sum as _sum
)
from pyspark.sql.types import FloatType
from pyspark.ml.feature import (
    Tokenizer, StopWordsRemover, CountVectorizer, 
    VectorAssembler, StandardScaler
)
from pyspark.ml.clustering import LDA, KMeans
from pyspark.ml import Pipeline
# Sentiment scores are already computed in parquet data by the speed layer
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class BlueskyBatchPipeline:
    """Batch Layer for historical Bluesky data analysis with sentiment"""
    
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("BlueskyBatchLayer") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.adaptive.skewJoin.enabled", "true") \
            .config("spark.sql.shuffle.partitions", "10") \
            .config("spark.sql.files.maxPartitionBytes", "134217728") \
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
            .config("spark.kryoserializer.buffer.max", "512m") \
            .config("spark.sql.parquet.compression.codec", "snappy") \
            .config("spark.sql.parquet.filterPushdown", "true") \
            .config("spark.sql.parquet.mergeSchema", "false") \
            .config("spark.sql.autoBroadcastJoinThreshold", "10485760") \
            .getOrCreate()
        
        logger.info("✅ Spark Session initialized with performance optimizations:")
        logger.info("   - Adaptive Query Execution (AQE): ENABLED")
        logger.info("   - Kryo Serialization: ENABLED")
        logger.info("   - Parquet Filter Pushdown: ENABLED")
        logger.info("   - Auto Broadcast Join: 10MB threshold")
        
        self.raw_path = "hdfs://namenode:9000/user/bluesky/processed"
        self.analytics_path = "hdfs://namenode:9000/user/bluesky/batch/analytics"
        self.models_path = "hdfs://namenode:9000/user/bluesky/batch/models"

    def analyze_sentiment_trends(self, days=7):
        """
        Analyze sentiment trends over time from historical data.
        """
        logger.info(f"📊 Analyzing sentiment trends for last {days} days...")
        try:
            # Read processed data from HDFS
            df = self.spark.read.parquet(self.raw_path)
            
            # Sentiment analysis by hashtag and time
            sentiment_trends = df.groupBy("date", "primary_hashtag").agg(
                count("id").alias("total_posts"),
                avg("sentiment_score").alias("avg_sentiment"),
                _sum(when(col("sentiment_category") == "positive", 1).otherwise(0)).alias("positive_count"),
                _sum(when(col("sentiment_category") == "negative", 1).otherwise(0)).alias("negative_count"),
                _sum(when(col("sentiment_category") == "neutral", 1).otherwise(0)).alias("neutral_count")
            ).orderBy(col("total_posts").desc())
            
            logger.info("\n📈 Top Trending Hashtags with Sentiment:")
            sentiment_trends.show(20, truncate=False)
            
            # Save analytics
            sentiment_trends.write \
                .mode("overwrite") \
                .parquet(f"{self.analytics_path}/sentiment_trends")
            
            logger.info(f"✅ Sentiment trends saved to {self.analytics_path}/sentiment_trends")
            return sentiment_trends
        except Exception as e:
            logger.error(f"❌ Error in sentiment analysis: {e}")
            return None

    def run_topic_modeling(self, num_topics=5):
        """
        LDA Topic Modeling on Bluesky text data.
        """
        logger.info(f"🔍 Running LDA Topic Modeling ({num_topics} topics)...")
        try:
            df = self.spark.read.parquet(self.raw_path)
            
            # Clean and prepare text
            df_clean = df \
                .withColumn("clean_text", lower(col("text"))) \
                .withColumn("clean_text", regexp_replace("clean_text", "[^a-zA-Z\\s]", "")) \
                .filter(col("clean_text") != "")
            
            # Text Preprocessing Pipeline
            tokenizer = Tokenizer(inputCol="clean_text", outputCol="words")
            remover = StopWordsRemover(inputCol="words", outputCol="filtered")
            cv = CountVectorizer(inputCol="filtered", outputCol="features", vocabSize=1000, minDF=2.0)
            
            lda = LDA(k=num_topics, maxIter=10)
            
            pipeline = Pipeline(stages=[tokenizer, remover, cv, lda])
            model = pipeline.fit(df_clean)
            
            # Show Topics
            lda_model = model.stages[-1]
            topics = lda_model.describeTopics(5)
            logger.info("\n🏷️  Discovered Topics:")
            topics.show(truncate=False)
            
            # Save model
            model.write().overwrite().save(f"{self.models_path}/lda_model")
            logger.info(f"✅ LDA model saved to {self.models_path}/lda_model")
            
            return model
        except Exception as e:
            logger.error(f"❌ Error in topic modeling: {e}")
            return None

    def analyze_hashtag_clusters(self, k=5):
        """
        K-Means Clustering on hashtag behavior (volume vs sentiment).
        """
        logger.info(f"🎯 Running Hashtag Clustering (K={k})...")
        try:
            df = self.spark.read.parquet(self.raw_path)
            
            # Aggregation by hashtag
            hashtag_features = df.groupBy("primary_hashtag").agg(
                count("id").alias("post_volume"),
                avg("sentiment_score").alias("avg_sentiment"),
                stddev("sentiment_score").alias("sentiment_volatility")
            ).filter(col("post_volume") > 5)  # Filter low-volume hashtags
            
            # Feature Assembler
            assembler = VectorAssembler(
                inputCols=["post_volume", "avg_sentiment", "sentiment_volatility"], 
                outputCol="features"
            )
            
            # Scaling
            scaler = StandardScaler(inputCol="features", outputCol="scaledFeatures")
            
            # K-Means
            kmeans = KMeans(featuresCol="scaledFeatures", k=k, seed=42)
            
            pipeline = Pipeline(stages=[assembler, scaler, kmeans])
            model = pipeline.fit(hashtag_features)
            
            # Predictions
            predictions = model.transform(hashtag_features)
            
            logger.info("\n📊 Hashtag Cluster Distribution:")
            predictions.groupBy("prediction").count().orderBy("prediction").show()
            
            logger.info("\n🏷️  Sample Hashtags by Cluster:")
            predictions.select(
                "primary_hashtag", "post_volume", "avg_sentiment",
                "sentiment_volatility", "prediction"
            ).orderBy(col("post_volume").desc()).show(20, truncate=False)
            
            # Save results
            predictions.write \
                .mode("overwrite") \
                .parquet(f"{self.analytics_path}/hashtag_clusters")
            
            logger.info(f"✅ Clustering results saved to {self.analytics_path}/hashtag_clusters")
            
            return model
        except Exception as e:
            logger.error(f"❌ Error in clustering: {e}")
            return None

    def get_summary_stats(self):
        """
        Generate summary statistics for monitoring dashboards.
        """
        logger.info("📈 Generating summary statistics...")
        try:
            df = self.spark.read.parquet(self.raw_path)
            
            # Overall stats
            total_posts = df.count()
            unique_hashtags = df.select("primary_hashtag").distinct().count()
            avg_sentiment = df.agg(avg("sentiment_score")).collect()[0][0]
            
            # Sentiment distribution
            sentiment_dist = df.groupBy("sentiment_category").count()
            
            logger.info(f"""
            ═══════════════════════════════════════════
            📊 BLUESKY ANALYTICS SUMMARY
            ═══════════════════════════════════════════
            Total Posts Analyzed: {total_posts:,}
            Unique Hashtags: {unique_hashtags:,}
            Average Sentiment: {avg_sentiment:.3f}
            ═══════════════════════════════════════════
            """)
            
            logger.info("\n💭 Sentiment Distribution:")
            sentiment_dist.show()
            
            return {
                "total_posts": total_posts,
                "unique_hashtags": unique_hashtags,
                "avg_sentiment": avg_sentiment
            }
        except Exception as e:
            logger.error(f"❌ Error generating stats: {e}")
            return None

if __name__ == "__main__":
    logger.info("🚀 Starting Bluesky Batch Processing Pipeline...\n")
    
    pipeline = BlueskyBatchPipeline()
    
    # 1. Summary Statistics
    stats = pipeline.get_summary_stats()
    
    if stats and stats["total_posts"] > 0:
        # 2. Sentiment Trend Analysis
        pipeline.analyze_sentiment_trends(days=7)
        
        # 3. Topic Modeling (if enough data)
        if stats["total_posts"] > 100:
            pipeline.run_topic_modeling(num_topics=5)
        
        # 4. Hashtag Clustering
        if stats["unique_hashtags"] > 10:
            pipeline.analyze_hashtag_clusters(k=5)
        
        logger.info("\n✅ Batch processing pipeline completed successfully!")
    else:
        logger.warning("⚠️  Not enough data for batch processing yet. Keep streaming...")
