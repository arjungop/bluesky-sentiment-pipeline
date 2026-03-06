#!/bin/bash

# Activate venv if it exists
if [ -d "venv" ]; then
    source venv/bin/activate
elif [ -d "../venv" ]; then
    source ../venv/bin/activate
fi

echo "🎭 Starting FAKE Reddit Data Feed..."
echo "Press Ctrl+C to stop."

python src/ingestion/mock_producer.py
