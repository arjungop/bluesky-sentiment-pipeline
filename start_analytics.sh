#!/bin/bash

echo "🚀 Starting Spark Streaming Speed Layer..."

# Ensure we have the necessary Spark packages for Kafka
# Using docker exec to run inside the container (avoids local Java/Network issues)
docker exec -u 0 spark-master /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --master spark://spark-master:7077 \
  --py-files /app/src/speed/sentiment_analyzer.py,/app/src/speed/tech_classifier.py \
  /app/src/speed/stream_processor.py
