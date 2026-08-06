"""
This file is a Kafka consumer wrapped in a small FastAPI app.

It exposes two endpoints:
  - GET /trigger       starts a background loop that continuously
                        listens for new messages on the "fastapi-topic"
                        Kafka topic and prints each one as it arrives.
  - GET /stop-trigger   signals that background loop to stop listening.

The listening happens in the background (using asyncio), so hitting
/trigger responds instantly instead of making the browser wait forever
while it listens for new messages.
"""

from fastapi import FastAPI
import asyncio 
from kafka import KafkaConsumer
import json
 
# Constants Section
KAFKA_BROKER_URL = 'localhost:9092'
KAFKA_TOPIC = 'fastapi-topic'
KAFKA_CONSUMER_ID = 'fastapi-consumer-group'
 
stop_polling_event = asyncio.Event()
app = FastAPI()
 
 
def json_deserializer(value):
    if value is None:
        return
    try:
        return json.loads(value.decode('utf-8'))
    except:
        print("Unable to decode")
        return None
 
def create_kafka_consumer():
 
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_BROKER_URL],
        auto_offset_reset='earliest',
        group_id=KAFKA_CONSUMER_ID,
        value_deserializer=json_deserializer
    )
    return consumer
 
 
async def poll_consumer(consumer: KafkaConsumer):
 
    try:
        while not stop_polling_event.is_set():
            print("Trying to Poll again")
            records = consumer.poll(5000, 250) # Poll for messages with a timeout of 5 seconds and a max records of 250
            if records:
                for record in records.values():
                    for message in record:
                        m = message.value.get("message")
                        print(f"Received the message {m} from the topic of {message.topic}")
            await asyncio.sleep(1)  # Sleep for a second before polling again
    except Exception as e:
        print(f"Error available {e}")
    finally:
        print("Closing the consumer")
        consumer.close()
 
tasklist = []
@app.get("/trigger")
async def trigger_polling():
 
    if not tasklist:
        stop_polling_event.clear() # reset flag
        consumer = create_kafka_consumer()
        task = asyncio.create_task(poll_consumer(consumer))
        tasklist.append(task)
 
        return {"status": "Kafka polling has started"}
    return {"status" : "Kafka polling already triggered"}
 
@app.get("/stop-trigger")
async def stop_trigger():
    stop_polling_event.set()  
    if tasklist:
        tasklist.pop()
 
    return {"status": "Kafka polling stopped"}
 