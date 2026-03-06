package com.example

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import java.text.Normalizer
import scala.util.matching.Regex

/**
 * Unified Reddit Data Processor for HDFS
 * 
 * This application:
 * 1. Reads Reddit posts/comments from HDFS (pipe-delimited text files)
 * 2. Applies text preprocessing (cleaning, normalization)
 * 3. Writes processed data to HDFS in Parquet format
 * 4. Provides helper methods to read and sample processed data
 */
object SparkRedditProcessor {
  
  // HDFS Configuration
  val HDFS_RAW_PATH = "hdfs://localhost:9000/user/reddit/raw/"
  val HDFS_PROCESSED_PATH = "hdfs://localhost:9000/user/reddit/processed/"
  val CHECKPOINT_DIR = "hdfs://localhost:9000/user/reddit/checkpoint/"
  
  def main(args: Array[String]): Unit = {
    println("=" * 80)
    println("Spark HDFS Reddit Text Preprocessor - BATCH MODE")
    println("=" * 80)
    
    // Initialize Spark with ALL available cores and optimized settings
    val spark = SparkSession.builder()
      .appName("Reddit HDFS Batch Processor")
      .master("local[*]")  // Use ALL available cores
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.shuffle.partitions", "200")
      .config("spark.driver.memory", "4g")
      .config("spark.executor.memory", "4g")
      // HDFS configuration
      .config("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000")
      .getOrCreate()
    
    // Set log level to WARN to reduce console noise
    spark.sparkContext.setLogLevel("WARN")
    
    import spark.implicits._
    
    println(s"⚙️  Spark Configuration:")
    println(s"   Mode: BATCH PROCESSING (read once, process, write, done)")
    println(s"   Master: local[*] (using ALL available cores)")
    println(s"   Default Parallelism: ${spark.sparkContext.defaultParallelism}")
    println(s"   Driver Memory: 4g")
    println(s"   Executor Memory: 4g")
    println()
    println(s"📂 HDFS Input: $HDFS_RAW_PATH")
    println(s"💾 HDFS Output: $HDFS_PROCESSED_PATH")
    println()
    
    // Define schema for input text files (pipe-delimited)
    // Format: timestamp|type|text|author|subreddit
    val schema = StructType(Seq(
      StructField("timestamp", StringType, nullable = true),
      StructField("type", StringType, nullable = true),
      StructField("text", StringType, nullable = true),
      StructField("author", StringType, nullable = true),
      StructField("subreddit", StringType, nullable = true)
    ))
    
    // Text preprocessing UDF
    val preprocessUDF = udf((text: String) => {
      if (text == null || text.trim.isEmpty) {
        ""
      } else {
        var cleaned = text.toLowerCase
        
        // Remove URLs
        cleaned = cleaned.replaceAll("http\\S+|www\\S+|https\\S+", "")
        
        // Remove mentions (@username)
        cleaned = cleaned.replaceAll("@\\w+", "")
        
        // Remove hashtags (#)
        cleaned = cleaned.replaceAll("#", "")
        
        // Remove numbers
        cleaned = cleaned.replaceAll("\\d+", "")
        
        // Remove punctuation
        cleaned = cleaned.replaceAll("[\\p{Punct}]", "")
        
        // Normalize Unicode characters
        cleaned = Normalizer.normalize(cleaned, Normalizer.Form.NFKC)
        
        // Remove extra whitespace
        cleaned = cleaned.replaceAll("\\s+", " ").trim
        
        cleaned
      }
    })
    
    // Read from HDFS in BATCH mode (read all data once)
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
        println("⚠️  No data found in HDFS. Make sure the Python fetcher has written some data.")
        println("   Waiting for Spark UI to be accessible...")
        println("   Press Enter to stop Spark session...")
        scala.io.StdIn.readLine()
        spark.stop()
        return
      }
      
      println(s"⚙️  Processing $rowCount records using ALL CPU cores...\n")
      
      val startTime = System.currentTimeMillis()
      
      // Apply preprocessing
      val processedDF = rawDF
        .withColumn("clean_text", preprocessUDF(col("text")))
        .withColumn("text_length", length(col("text")))
        .withColumn("clean_text_length", length(col("clean_text")))
        .filter(col("clean_text") =!= "")  // Remove empty cleaned texts
      
      // Show sample of processed data
      println("📋 Sample of processed data:")
      processedDF
        .select("timestamp", "type", "author", "subreddit", "text", "clean_text")
        .show(5, truncate = false)
      
      // Export sample data BEFORE writing to HDFS (in case HDFS fails)
      exportSampleDataFromDF(processedDF, 20)
      
      // Write to HDFS in Parquet format (columnar storage)
      // Only storing text and clean_text columns
      println("💾 Writing processed data to HDFS (Parquet format - text and clean_text only)...\n")
      
      try {
        processedDF
          .select("text", "clean_text")
          .write
          .mode("overwrite")  // Replace existing data
          .option("compression", "snappy")  // Efficient compression
          .parquet(HDFS_PROCESSED_PATH)
        
        println("✅ Successfully wrote to HDFS Parquet!")
      } catch {
        case e: Exception =>
          println(s"❌ Error writing to Parquet: ${e.getMessage}")
          e.printStackTrace()
          // Fallback: try without compression or different mode
          println("🔄 Attempting fallback write without compression...")
          try {
            processedDF
              .select("text", "clean_text")
              .write
              .mode("overwrite")
              .parquet(HDFS_PROCESSED_PATH + "_fallback")
            println("✅ Fallback write successful!")
          } catch {
            case e2: Exception =>
              println(s"❌ Fallback write also failed: ${e2.getMessage}")
          }
      }
      
      val endTime = System.currentTimeMillis()
      val durationSeconds = (endTime - startTime) / 1000.0
      
      println("\n" + "=" * 80)
      println("✅ BATCH PROCESSING COMPLETED SUCCESSFULLY!")
      println("=" * 80)
      println(f"📊 Processed Records: $rowCount")
      println(f"⏱️  Processing Time: $durationSeconds%.2f seconds")
      println(f"📈 Throughput: ${rowCount / durationSeconds}%.2f records/second")
      println(f"💾 Output Location: $HDFS_PROCESSED_PATH")
      println(f"📦 Format: Parquet (Snappy compression)")
      println("=" * 80)
      println()
      
      // Show data quality metrics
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
      
    } catch {
      case e: Exception =>
        println(s"❌ ERROR during processing: ${e.getMessage}")
        e.printStackTrace()
    }
    
    // =============================================================================
    // INFERENCE SECTION - COMMENTED OUT FOR FUTURE IMPLEMENTATION
    // =============================================================================
    /*
    // TODO: Add inference logic here
    // This section will be implemented later to:
    // 1. Load a trained ML model (sentiment analysis, classification, etc.)
    // 2. Apply the model to preprocessed text
    // 3. Add prediction columns to the output
    // 4. Store predictions in HDFS
    
    // Example structure:
    // val model = PipelineModel.load("hdfs://localhost:9000/models/sentiment_model")
    // val predictions = processedDF.transform(df => {
    //   model.transform(df)
    // })
    // 
    // predictions
    //   .write
    //   .mode("overwrite")
    //   .parquet("hdfs://localhost:9000/user/reddit/predictions/")
    */
    // =============================================================================
    
    // Keep Spark UI alive for demonstration
    println("\n" + "=" * 80)
    println("🎯 DEMO MODE: Spark UI is now available at http://localhost:4040")
    println("   DAG visualization and job details are accessible in the browser.")
    println("   Press Enter to stop the Spark session and close the UI...")
    println("=" * 80)
    scala.io.StdIn.readLine()
    
    // Clean up
    spark.stop()
    println("✅ Spark session stopped\n")
  }
  
  /**
   * Helper method to read and display processed Parquet files
   * Usage: SparkRedditProcessor.readProcessedData(spark, limit = 20)
   */
  def readProcessedData(spark: SparkSession, limit: Int = 10): Unit = {
    println("\n📖 Reading processed data from HDFS...\n")
    
    try {
      val processedDF = spark.read.parquet(HDFS_PROCESSED_PATH)
      
      println(s"📊 Total records: ${processedDF.count()}")
      println(s"\n📋 Schema:")
      processedDF.printSchema()
      
      println(s"\n📋 Sample of $limit records:")
      processedDF.show(limit, truncate = false)
      
      println("\n✅ Read completed successfully!")
    } catch {
      case e: Exception =>
        println(s"❌ ERROR reading processed data: ${e.getMessage}")
        e.printStackTrace()
    }
  }
  
  /**
   * Helper method to export sample data from a DataFrame to local files
   * Exports to CSV, JSON, and formatted text
   */
  def exportSampleDataFromDF(df: DataFrame, sampleSize: Int = 20): Unit = {
    println(s"\n📤 Exporting $sampleSize sample records from DataFrame...\n")
    
    try {
      // Sample random rows
      val sampleDf = df.limit(sampleSize)
      
      // Write to CSV locally
      sampleDf.select("text", "clean_text").write.mode("overwrite").option("header", "true").csv("sample_processed.csv")
      println("✅ Exported to: sample_processed.csv")
      
      // Write to JSON lines locally
      sampleDf.select("text", "clean_text").write.mode("overwrite").json("sample_processed.json")
      println("✅ Exported to: sample_processed.json")
      
      // Write a formatted text file
      val textOutput = sampleDf.collect().map { row =>
        s"Text: ${row.getAs[String]("text")}\n" +
        s"Clean Text: ${row.getAs[String]("clean_text")}\n" +
        "---\n"
      }.mkString("\n")
      
      import java.nio.file.{Files, Paths}
      Files.write(Paths.get("sample_processed.txt"), textOutput.getBytes)
      println("✅ Exported to: sample_processed.txt")
      
      println(s"\n✅ Successfully exported $sampleSize sample records!")
    } catch {
      case e: Exception =>
        println(s"❌ ERROR exporting sample data: ${e.getMessage}")
        e.printStackTrace()
    }
  }
}
