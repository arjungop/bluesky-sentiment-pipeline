
from kafka import KafkaProducer
import json
p = KafkaProducer(bootstrap_servers=["localhost:9092"], value_serializer=lambda v: json.dumps(v).encode())
p.send("reddit-events", {"type":"test","msg":"hello"})
p.flush()
