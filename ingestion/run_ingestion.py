import os
import time
import yaml
from dotenv import load_dotenv

from rss_reader import fetch_and_normalize_feed
from kafka_producer import NewsKafkaProducer

def load_config(config_path="config/sources.yml") -> dict:
    with open(config_path, 'r') as f:
        return yaml.safe_load(f)

def main():
    load_dotenv()
    
    # 1. Initialize Kafka Producer
    bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    topic = os.getenv('KAFKA_RAW_TOPIC', 'news.raw')
    producer = NewsKafkaProducer(bootstrap_servers, topic)
    
    # 2. Load sources
    config = load_config()
    sources = config.get('sources', [])
    
    print(f"Starting ingestion for {len(sources)} sources...")
    
    # 3. Continuous Ingestion Loop
    try:
        while True:
            for source in sources:
                try:
                    # Fetch and parse
                    articles = fetch_and_normalize_feed(source)
                    
                    # Publish to Kafka
                    for article in articles:
                        producer.publish_article(article)
                        
                except Exception as e:
                    print(f"ERROR: Failed processing source {source.get('name')}: {e}")
            
            # Flush batch
            producer.flush()
            
            print("Batch complete. Sleeping for 60 seconds...")
            time.sleep(60)
            
    except KeyboardInterrupt:
        print("Ingestion stopped by user.")
    finally:
        producer.flush()

if __name__ == "__main__":
    main()
