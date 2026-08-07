import os
import json
from dotenv import load_dotenv
from confluent_kafka import Producer

# Load environment variables
load_dotenv()

# Configure Producer
conf = {
    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
    'client.id': 'test-python-producer'
}

producer = Producer(conf)
topic = os.getenv('KAFKA_RAW_TOPIC', 'news.raw')

# Dummy article
dummy_event = {
    "article_id": "test_123",
    "source": "System",
    "title": "Hello Kafka",
    "url": "http://localhost",
    "published_at": "2026-08-07T10:00:00Z"
}

# Delivery callback function
def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} [Partition: {msg.partition()}] at offset {msg.offset()}")

# Serialize and produce
print(f"Sending message to {topic}...")
producer.produce(
    topic=topic,
    key=dummy_event["article_id"].encode('utf-8'),
    value=json.dumps(dummy_event).encode('utf-8'),
    callback=delivery_report
)

# Wait for background thread to finish delivering
producer.flush()
