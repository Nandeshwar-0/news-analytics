import json 
from confluent_kafka import Producer 

class NewsKafkaProducer:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.topic = topic
        conf = {
            'bootstrap.servers': bootstrap_servers,
            'client.id':'python-news-ingestion'
        }   

        # Initialise connection
        self.producer = Producer(conf)

    def delivery_report(self, err, msg):
        """Called once for each message produced to indicate delivery result."""
        if err is not None:
            print(f"ERROR: Message delivery failed: {err}")

        print(f"DEBUG: Delivered to {msg.topic()} [{msg.partition()}]")

    def publish_article(self, article: dict):
        """Serializes and publishes a single article dictionary to Kafka."""
        try:
            # The key ensures all updates to the same article go to the same partition
            key = article["article_id"].encode('utf-8')
            
            # Serialize the dictionary to JSON bytes
            value = json.dumps(article).encode('utf-8')
            
            self.producer.produce(
                topic=self.topic,
                key=key,
                value=value,
                callback=self.delivery_report
            )
            # We explicitly tell the producer to poll for delivery callbacks
            self.producer.poll(0)
            
        except Exception as e:
            print(f"CRITICAL ERROR: Failed to publish article {article.get('article_id')}. Reason: {e}")
            # In production, this is where you'd send to a Dead Letter Queue (DLQ)

    def flush(self):
        """Wait for any outstanding messages to be delivered and delivery reports received."""
        print("Flushing Kafka producer...")
        self.producer.flush()