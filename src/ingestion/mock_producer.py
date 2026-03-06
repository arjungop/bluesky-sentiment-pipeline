"""
Mock Bluesky Producer — Generates fake tech posts for local testing.
Sends Bluesky-style payloads to the 'bluesky-stream' Kafka topic.
"""
import json
import time
import random
import uuid
from kafka import KafkaProducer
from datetime import datetime, timezone

# Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
KAFKA_TOPIC = 'bluesky-stream'

TECH_TEXTS = [
    "Just tried the new GPT-5 model and it's absolutely fire 🔥 #AI #LLM",
    "Kubernetes 1.30 release is goated, the autoscaling improvements are insane #DevOps #k8s",
    "This new React Server Components pattern is bussin no cap #WebDev #React",
    "Another massive data breach at a Fortune 500 company #cybersecurity #infosec",
    "PyTorch 3.0 just dropped with huge performance gains on Apple Silicon #ML #Python",
    "The deployment is COOKED, rollback now #DevOps #CI",
    "Vibe coded a whole app in 3 hours with Claude #AI #Coding",
    "Reading about transformer architectures for my NLP project #MachineLearning",
    "New NVIDIA GPU benchmarks are absolutely cracked for ML workloads #Hardware #GPU",
    "Docker Compose v3 makes local dev so much easier #Docker #DevOps",
    "Working on a new microservice in Go, the concurrency model is peak #Golang",
    "This API is so mid, nobody should use it #WebDev #REST",
    "Big W for the open source community today #OpenSource #GitHub",
    "Massive cloud outage taking down prod again #AWS #Cloud",
    "Just shipped a massive feature, users love it! #SoftwareEngineering",
    "The new TypeScript 6.0 type system improvements are next level #TypeScript #WebDev",
    "Common Web3 L fr #Blockchain #Crypto",
    "Fine-tuning LLaMA on custom dataset, early results look promising #LLM #ML",
    "Rust memory safety catching bugs that C++ missed for years #Rust #Programming",
    "Google Cloud just released a new managed Kubernetes service update #GCP #k8s",
    "Arduino ESP32 project for home automation is coming along nicely #IoT #Arduino",
    "Raspberry Pi cluster running a distributed database — it works! #RaspberryPi #Hardware",
    "It is what it is. We adapt or we die. #DevOps",
    "Oh wow, great! I love being laid off right before the holidays, thanks company",
    "The tech is cracked, but the ethics are kinda sus #AI",
]

DIDS = [f"did:plc:{uuid.uuid4().hex[:24]}" for _ in range(10)]


def create_producer():
    return KafkaProducer(
        bootstrap_servers=[KAFKA_BOOTSTRAP_SERVERS],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )


def generate_fake_post():
    """Generate a random fake Bluesky tech post matching pipeline schema."""
    import re
    text = random.choice(TECH_TEXTS)
    hashtags = [t.lower() for t in re.findall(r'#(\w+)', text)]

    return {
        'id': str(uuid.uuid4()),
        'did': random.choice(DIDS),
        'text': text,
        'hashtags': hashtags,
        'created_at': datetime.now(timezone.utc).isoformat(),
    }


def main():
    print("Starting MOCK Bluesky Producer...")
    print(f"Target Kafka: {KAFKA_BOOTSTRAP_SERVERS}, Topic: {KAFKA_TOPIC}")

    try:
        producer = create_producer()
    except Exception as e:
        print(f"Failed to connect to Kafka: {e}")
        return

    count = 0
    try:
        while True:
            data = generate_fake_post()
            producer.send(KAFKA_TOPIC, data)
            count += 1
            print(f"[{count}] Sent: {data['text'][:60]}...")
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("Stopping mock producer...")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
