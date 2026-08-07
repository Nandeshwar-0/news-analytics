import os
import json
from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaError, KafkaException

load_dotenv()

conf = {
    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
    'group.id': 'test-consumer-group-1',
    'auto.offset.reset': 'earliest',  # Very important for testing!
    # 'debug': 'cgrp,fetch'
}

consumer = Consumer(conf)
topic = os.getenv('KAFKA_RAW_TOPIC', 'news.raw')

# Subscribe to topic
consumer.subscribe([topic])

print(f"Listening to {topic}... (Press Ctrl+C to stop)")

try:
    while True:
        # Poll for new messages (timeout of 1 second)
        msg = consumer.poll(timeout=1.0)
        
        if msg is None:
            continue
            
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                # End of partition reached
                print(f"%% {msg.topic()} [{msg.partition()}] reached end at offset {msg.offset()}")
            elif msg.error():
                raise KafkaException(msg.error())
        else:
            # We got a message!
            key = msg.key().decode('utf-8') if msg.key() else None
            value = json.loads(msg.value().decode('utf-8'))
            
            print(f"\n--- New Message ---")
            print(f"Topic: {msg.topic()}, Partition: {msg.partition()}, Offset: {msg.offset()}")
            print(f"Key: {key}")
            print(f"Value: {json.dumps(value, indent=2)}")
            
            # Since this is just a test, break after receiving one message
            break
            
except KeyboardInterrupt:
    print("Aborted by user.")
finally:
    # Close down consumer to commit final offsets.
    consumer.close()
