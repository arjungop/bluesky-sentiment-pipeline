import pandas as pd
import psycopg2
import os

conn = psycopg2.connect(
    host="127.0.0.1", port=5434, dbname="airflow", user="airflow", password="airflow"
)
df = pd.read_sql("SELECT sentiment_category, model_score FROM bluesky_sentiment", conn)

print(f"Total rows: {len(df)}")
# Neutral: model_score between -0.2 and 0.2
# Positive: model_score > 0.8
# Negative: model_score < -0.8
high_conf = df[
    ((df["sentiment_category"] == "neutral") & (df["model_score"].between(-0.2, 0.2))) |
    ((df["sentiment_category"] == "positive") & (df["model_score"] > 0.8)) |
    ((df["sentiment_category"] == "negative") & (df["model_score"] < -0.8))
]
print(f"High confidence rows: {len(high_conf)}")
print(high_conf["sentiment_category"].value_counts())
