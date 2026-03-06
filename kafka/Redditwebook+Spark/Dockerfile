# Base image
FROM python:3.11-slim

# Set working directory
WORKDIR /app

# Copy requirements and script
COPY requirements.txt .
COPY praw_to_hdfs.py .

# Install dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Environment variables (can be overridden by k8s)
ENV REDDIT_CLIENT_ID=""
ENV REDDIT_CLIENT_SECRET=""
ENV REDDIT_USER_AGENT=""
ENV SUBREDDIT="all"
ENV HDFS_URL="http://namenode:9870"
ENV HDFS_RAW_PATH="/user/reddit/raw/"

# Run the script
CMD ["python", "praw_to_hdfs.py"]
