import json
import time
import random
import uuid
import sys
from datetime import datetime, timedelta
from confluent_kafka import Producer

KAFKA_BROKER = 'localhost:29092'
TOPIC_NAME = 'user_activity'

EVENT_TYPES = ['page_view', 'click', 'session_start', 'session_end']
PAGES = ['/home', '/products', '/cart', '/checkout', '/blog', '/contact']
USERS = [f'user_{i}' for i in range(1, 21)]  # 20 distinct users

def receipt(err, msg):
    if err is not None:
        print(f"Error: {err}")
    else:
        print(f"Produced message on topic {msg.topic()} with value of {msg.value().decode('utf-8')}")

def create_event(user_id=None, late_data=False):
    if not user_id:
        user_id = random.choice(USERS)
        
    event_time = datetime.utcnow()
    
    if late_data:
        # Generate an event that is 3-4 minutes in the past
        delay_minutes = random.randint(3, 4)
        event_time = event_time - timedelta(minutes=delay_minutes)
        print(f"--- GENERATING LATE DATA: {delay_minutes} minutes late ---")
        
    event_type = random.choice(EVENT_TYPES)
    
    # Simple logic for sessions
    if event_type == 'session_start':
        pass # just a start
    
    event = {
        "event_time": event_time.strftime('%Y-%m-%dT%H:%M:%SZ'),
        "user_id": user_id,
        "page_url": random.choice(PAGES),
        "event_type": event_type
    }
    return event

def main():
    print(f"Starting producer, connecting to {KAFKA_BROKER}")
    producer = Producer({
        'bootstrap.servers': KAFKA_BROKER
    })
    
    # Make sure we occasionally send late data
    message_count = 0
    
    try:
        while True:
            # Produce a normal event
            event = create_event(late_data=False)
            producer.produce(TOPIC_NAME, json.dumps(event).encode('utf-8'), callback=receipt)
            
            message_count += 1
            
            # Every ~20 messages, produce some late data
            if message_count % 20 == 0:
                late_evt = create_event(late_data=True)
                producer.produce(TOPIC_NAME, json.dumps(late_evt).encode('utf-8'), callback=receipt)
            
            producer.poll(0)
            
            # Send events every 1-2 seconds
            time.sleep(random.uniform(0.5, 2.0))
            
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.flush()

if __name__ == "__main__":
    main()
