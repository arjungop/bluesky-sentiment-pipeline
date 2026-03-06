#!/bin/bash

# Check if .env exists, if not create from example (but we don't strictly need it for Bluesky)
if [ ! -f .env ]; then
    echo "⚠️  .env file not found! Creating .env from .env.example..."
    cp .env.example .env
fi

# Load environment variables from .env
export $(grep -v '^#' .env | xargs)

# Activate venv if it exists (check current or parent dir)
if [ -d "venv" ]; then
    source venv/bin/activate
elif [ -d "../venv" ]; then
    source ../venv/bin/activate
fi

echo "🚀 Starting Bluesky Live Feed (Producer)..."
# Run the Bluesky Producer
python3 src/ingestion/bluesky_producer.py
