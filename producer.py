import json
import time
import random
import logging
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

# Configure structured logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger("DataGenerator")

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092', 'host.docker.internal:9092']
KAFKA_TOPIC = "ecommerce_topic"

CATEGORIES = ["Electronics", "Clothing", "Home & Kitchen", "Sports", "Toys"]
PAYMENT_METHODS = ["Credit Card", "PayPal", "Debit Card", "Stripe", "Crypto"]

def get_kafka_producer(retries=5, delay=5):
    """
    Initialize Kafka Producer with retry logic.
    """
    for attempt in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                retries=5,
                acks='all'
            )
            logger.info("Successfully connected to Kafka.")
            return producer
        except KafkaError as e:
            logger.warning(f"Kafka connection failed (Attempt {attempt+1}/{retries}). Retrying in {delay}s... Error: {e}")
            time.sleep(delay)
    logger.error("Could not connect to Kafka after multiple retries.")
    raise Exception("Kafka connection failed")

import csv

DATASET_PATH = "Online Retail.csv"

def stream_dataset(producer):
    """
    Reads from Online Retail.csv and streams it over Kafka in real-time.
    """
    logger.info(f"Loading dataset from {DATASET_PATH}...")
    try:
        with open(DATASET_PATH, mode='r', encoding='utf-8-sig') as f:
            reader = csv.DictReader(f)
            event_count = 0
            
            for row in reader:
                # Skip invalid rows
                if not row.get("InvoiceNo") or not row.get("StockCode"):
                    continue
                    
                user_id = row.get("CustomerID", "Guest").strip()
                if not user_id:
                    user_id = "Guest"
                    
                product_id = row.get("StockCode", "Unknown").strip()
                
                # Randomize missing specific categories or use country roughly
                category = random.choice(CATEGORIES) 
                
                try:
                    price = round(float(row.get("UnitPrice", 0)), 2)
                    quantity = int(row.get("Quantity", 1))
                except ValueError:
                    continue
                    
                if quantity < 0 or price < 0:
                    continue # Skip returns/adjustments for simpler KPIs
                    
                payment_method = random.choice(PAYMENT_METHODS)
                
                # Use current timestamp for real-time visualization effectiveness
                timestamp = datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')
                
                event = {
                    "user_id": user_id,
                    "product_id": product_id,
                    "category": category,
                    "price": price,
                    "quantity": quantity,
                    "payment_method": payment_method,
                    "timestamp": timestamp
                }

                producer.send(KAFKA_TOPIC, key=event["user_id"], value=event)
                event_count += 1
                
                if event_count % 100 == 0:
                    logger.info(f"Streamed {event_count} events from dataset...")
                
                # Simulate real-time delay (e.g. 10 events per sec)
                # Add bursts sometimes
                if random.random() < 0.05:
                    time.sleep(0.5) 
                else:
                    time.sleep(0.05)
                    
    except Exception as e:
        logger.error(f"Error reading dataset: {e}")

def main():
    producer = get_kafka_producer()
    
    logger.info(f"Starting e-commerce event streaming on topic: {KAFKA_TOPIC}")
    
    try:
        # Stream the dataset continuously
        while True:
            stream_dataset(producer)
            logger.info("Reached end of dataset. Restarting stream loop...")
            time.sleep(5)
            
    except KeyboardInterrupt:
        logger.info("Shutting down data generator...")
    except Exception as e:
        logger.error(f"Producer encountered an error: {e}")
    finally:
        producer.flush()
        producer.close()
        logger.info("Producer closed safely.")

if __name__ == "__main__":
    main()

