"""
This file is a FastAPI producer app for Kafka.

On startup, it checks whether the "fastapi-topic" Kafka topic exists,
and creates it if it doesn't (see the lifespan function below).

It exposes a POST endpoint that accepts a message and sends it to
Kafka. Four versions of that endpoint are included (only Version 1 is
currently active - the rest are commented out below), each showing a
different tradeoff between response speed and error handling:

  - Version 1: respond instantly, send to Kafka in the background,
               don't check if it worked
  - Version 2: wait for Kafka to confirm, let errors raise as a
               proper 500 response
  - Version 3: wait for Kafka to confirm, but catch errors ourselves
               and return a custom success/failure response
  - Version 4: same as Version 1, included to make the "fire and
               forget" choice explicit rather than accidental

Only one version should typically be active at a time - the others
are kept here, commented out, for comparison and learning purposes.
"""


from fastapi import FastAPI, BackgroundTasks
from kafka.admin import KafkaAdminClient, NewTopic 
from kafka_producer import produce_kafka_message
from contextlib import asynccontextmanager
from produce_schema import ProduceMessage

# Constant Section
KAFKA_BROKER_URL = 'localhost:9092'
KAFKA_TOPIC = 'fastapi-topic'
KAFKA_ADMIN_CLIENT= 'fastapi-admin-client'

@asynccontextmanager
async def lifespan(app: FastAPI):

    admin_client = KafkaAdminClient(
        bootstrap_servers= KAFKA_BROKER_URL,
        client_id= KAFKA_ADMIN_CLIENT
    )

    if not KAFKA_TOPIC in admin_client.list_topics():
        admin_client.create_topics(
            new_topics=[
                NewTopic(
                    name=KAFKA_TOPIC,
                    num_partitions=1,
                    replication_factor=1
                )
            ],
            validate_only=False
        )
    # admin_client.delete_topics(topics=[KAFKA_TOPIC])
    yield # seperation point

app = FastAPI(lifespan=lifespan)


# VERSION 1: Background task, no validation
# - We respond to the client IMMEDIATELY, before Kafka has even
#   attempted to send the message.
# - The actual Kafka send happens afterwards, in the background.
# - We never check whether it succeeded or failed - if it fails,
#   the client has no way of knowing (it only gets logged server-side
#   via the print(error) inside produce_kafka_message's except block).
# - Fastest possible response time for the client.
# - Best for: cases where losing a message occasionally is acceptable,
#   and speed matters more than certainty (e.g. analytics events,
#   logging, non-critical notifications).
@app.post("/produce/message/1", tags=["Produce Message"])
async def produce_message_v1(message: ProduceMessage, background_tasks: BackgroundTasks):
    background_tasks.add_task(produce_kafka_message, message)
    return {"message": "Message received, thank you for sending a message"}


# VERSION 2: Synchronous, respond only after Kafka send completes
# - No BackgroundTasks here - we call produce_kafka_message directly
#   and wait (block) until it finishes before returning a response.
# - Because we wait, if produce_kafka_message raises the
#   HTTPException (Kafka send failed), that error is raised right
#   here and FastAPI sends a proper 500 error back to the client -
#   they will actually know something went wrong.
# - Slower response time than Version 1, since the client has to
#   wait for the full Kafka round-trip (send + flush).
# - Best for: cases where the client needs confirmation that the
#   message was actually accepted before moving on (e.g. financial
#   transactions, critical order events).
@app.post("/produce/message/2", tags=["Produce Message"])
async def produce_message_v2(message: ProduceMessage):
    produce_kafka_message(message)
    return {"message": "Thank you! Your message was sent to Kafka."}


# VERSION 3: Synchronous, but we manually catch and inspect the result
# - Same as Version 2 (we wait for Kafka before responding), but here
#   WE catch the exception ourselves instead of letting it bubble up
#   as an HTTPException automatically.
# - This lets us customize what the client sees on failure - for
#   example returning a 200 with a "failed" status field instead of
#   a hard 500 error, if that fits your API design better.
# - Still blocks the client until Kafka responds, same latency
#   tradeoff as Version 2, but gives us more control over the
#   response shape on both success and failure.
# - Best for: cases where you want confirmation AND a custom,
#   predictable response format regardless of success/failure.
@app.post("/produce/message/3", tags=["Produce Message"])
async def produce_message_v3(message: ProduceMessage):
    try:
        produce_kafka_message(message)
        return {"status": "success", "message": "Your message was sent to Kafka."}
    except Exception as error:
        return {"status": "failed", "message": "Something went wrong sending your message."}


# VERSION 4: Background task, but we don't even try to catch errors
# - Similar to Version 1 (respond immediately, Kafka send happens in
#   the background) - the difference is stylistic: this version makes
#   it explicit that we are intentionally not handling failures here
#   at the route level at all, relying entirely on
#   produce_kafka_message's own internal try/except to log problems.
# - Functionally very close to Version 1 - included mainly to show
#   that "fire and forget" is a deliberate choice, not an accident.
# - Best for: comparing side-by-side against Version 1 to see that
#   background-task response time doesn't change based on how much
#   error handling exists downstream - the client already left.
@app.post("/produce/message/4", tags=["Produce Message"])
async def produce_message_v4(message: ProduceMessage, background_tasks: BackgroundTasks):
    background_tasks.add_task(produce_kafka_message, message)
    return {"message": "Message received, thank you for sending a message"} 
