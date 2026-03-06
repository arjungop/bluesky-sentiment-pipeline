import pandas as pd
import psycopg2

conn = psycopg2.connect(
    host="127.0.0.1", port=5434, dbname="airflow", user="airflow", password="airflow"
)
df = pd.read_sql("SELECT sentiment_confidence FROM bluesky_sentiment LIMIT 20", conn)
print(df["sentiment_confidence"].tolist())
