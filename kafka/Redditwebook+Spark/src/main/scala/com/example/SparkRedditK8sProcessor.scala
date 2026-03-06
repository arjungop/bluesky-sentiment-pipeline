package com.example

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import java.text.Normalizer
import scala.util.matching.Regex

/**
 * Unified Reddit Data Processor for HDFS (Kubernetes-ready)
 *
 * Reads raw Reddit data from HDFS, cleans it, and writes Parquet back to HDFS.
 * Works in batch mode.
 */
object SparkRedditK8sProcessor {

  // ===================== HDFS CONFIG =====================
  val HDFS_RAW_PATH = "hdfs://namenode:9000/user/reddit/raw/"
  val HDFS_PROCESSED_PATH = "hdfs://namenode:9000/user/reddit/processed/"
  val CHECKPOINT_DIR = "hdfs://namenode:9000/user/reddit/checkpoint/"

  def main(args: Array[String]): Unit = {
    println("=" * 80)
    println("Spark HDFS Reddit Text Preprocessor - BATCH MODE (K8s)")
    println("=" * 80)

    // Initialize Spark session (no master - provided by spark-submit)
    val spark = SparkSession.builder()
      .appName("Reddit HDFS Batch Processor")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.shuffle.partitions", "200")
      .config("spark.driver.memory", "4g")
      .config("spark.executor.memory", "4g")
      .config("spark.hadoop.fs.defaultFS", HDFS_RAW_PATH)
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    println(s"📂 HDFS Input: $HDFS_RAW_PATH")
    println(s"💾 HDFS Output: $HDFS_PROCESSED_PATH")
    println(s"📌 Checkpoint Dir: $CHECKPOINT_DIR")

    // Schema for raw Reddit data
    val schema = StructType(Seq(
      StructField("timestamp", StringType, true),
      StructField("type", StringType, true),
      StructField("text", StringType, true),
      StructField("author", StringType, true),
      StructField("subreddit", StringType, true)
    ))

    // Text preprocessing UDF
    val preprocessUDF = udf((text: String) => {
      if (text == null || text.trim.isEmpty) ""
      else {
        var cleaned = text.toLowerCase
        cleaned = cleaned.replaceAll("http\\S+|www\\S+|https\\S+", "")
        cleaned = cleaned.replaceAll("@\\w+", "")
        cleaned = cleaned.replaceAll("#", "")
        cleaned = cleaned.replaceAll("\\d+", "")
        cleaned = cleaned.replaceAll("[\\p{Punct}]", "")
        cleaned = Normalizer.normalize(cleaned, Normalizer.Form.NFKC)
        cleaned.replaceAll("\\s+", " ").trim
      }
    })

    // ===================== READ HDFS =====================
    println("🚀 Reading data from HDFS...\n")
    try {
      val rawDF = spark.read
        .option("delimiter", "|")
        .option("header", "false")
        .option("mode", "DROPMALFORMED")
        .schema(schema)
        .csv(s"${HDFS_RAW_PATH}*.txt")

      val rowCount = rawDF.count()
      println(s"📊 Found $rowCount records in HDFS")
      if (rowCount == 0) {
        println("⚠️ No data found in HDFS. Exiting...")
        spark.stop()
        return
      }

      // ===================== PROCESS DATA =====================
      val startTime = System.currentTimeMillis()
      val processedDF = rawDF
        .withColumn("clean_text", preprocessUDF(col("text")))
        .withColumn("text_length", length(col("text")))
        .withColumn("clean_text_length", length(col("clean_text")))
        .filter(col("clean_text") =!= "")

      println("📋 Sample of processed data:")
      processedDF
        .select("timestamp", "type", "author", "subreddit", "text", "clean_text")
        .show(5, truncate = false)

      // ===================== WRITE TO HDFS =====================
      println("💾 Writing processed data to HDFS (Parquet)...")
      processedDF
        .select("text", "clean_text")
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(HDFS_PROCESSED_PATH)

      val durationSeconds = (System.currentTimeMillis() - startTime) / 1000.0
      println(f"✅ Batch Processing Completed: $rowCount records in $durationSeconds%.2f seconds")

      // ===================== DATA QUALITY METRICS =====================
      println("📊 Data Quality Metrics:")
      processedDF.agg(
        count("*").as("total_records"),
        avg("text_length").as("avg_text_length"),
        avg("clean_text_length").as("avg_clean_text_length")
      ).show()

      println("📊 Records by Type:")
      processedDF.groupBy("type").count().orderBy(desc("count")).show()

      println("📊 Top 10 Subreddits:")
      processedDF.groupBy("subreddit").count().orderBy(desc("count")).limit(10).show()

      // ===================== SPARK UI PORT FORWARD NOTE =====================
      println("\n🎯 Spark UI available inside driver pod on port 4040")
      println("To access Spark UI from your machine:")
      println("kubectl port-forward <driver-pod> 4040:4040")

    } catch {
      case e: Exception =>
        println(s"❌ ERROR during processing: ${e.getMessage}")
        e.printStackTrace()
    }

    spark.stop()
    println("✅ Spark session stopped\n")
  }
}
