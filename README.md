# FastAPI + Kafka Producer/Consumer

A small project exploring how FastAPI and Apache Kafka work together — one service **produces** messages to a Kafka topic, and a separate service **consumes** (reads) them, all triggered through simple HTTP endpoints.

## What this project does

- **Producer** (`fastapi-producer/`): a FastAPI app that accepts a message via a `POST` request and sends it to a Kafka topic called `fastapi-topic`. On startup, it automatically checks if that topic exists and creates it if not.
- **Consumer** (`fastapi-consumer/`): a separate FastAPI app with two `GET` endpoints — `/trigger` starts a background loop that continuously polls Kafka for new messages and prints them, and `/stop-trigger` stops that loop.
- **Kafka + Zookeeper**: run locally via Docker Compose (`docker-compose.yml`).

## Architecture

```
[Browser/Client] --POST--> [FastAPI Producer :8000] --> [Kafka Topic: fastapi-topic]
                                                                   |
[Browser/Client] --GET /trigger--> [FastAPI Consumer :8001] <-----+
                                    (polls Kafka in the background)
```

## Tech stack

- Python 3
- FastAPI
- kafka-python / kafka-python-ng
- Docker + Docker Compose (Confluent Kafka & Zookeeper images)
- Pydantic (for request validation)

## Project structure

```
FASTAPI-KAFKA/
├── docker-compose.yml       # spins up Kafka + Zookeeper
├── fastapi-producer/
│   ├── main.py               # FastAPI app, creates topic on startup, produce endpoints
│   ├── kafka_producer.py     # KafkaProducer setup + send logic
│   └── produce_schema.py     # Pydantic model for incoming messages
└── fastapi-consumer/
    └── main.py                # FastAPI app with /trigger and /stop-trigger endpoints
```

## How to run it locally

**1. Start Kafka and Zookeeper:**
```bash
docker-compose up -d
```

**2. Start the producer** (in one terminal):
```bash
cd fastapi-producer
python3 -m venv venv
source venv/bin/activate
pip install "fastapi[standard]" kafka-python
fastapi dev main.py
```
This runs on `http://127.0.0.1:8000`. Interactive docs at `/docs`.

**3. Start the consumer** (in a second terminal):
```bash
cd fastapi-consumer
python3 -m venv venv
source venv/bin/activate
pip install "fastapi[standard]" kafka-python-ng
fastapi dev main.py --port 8001
```
This runs on `http://127.0.0.1:8001`. Interactive docs at `/docs`.

**4. Test it end to end:**
- Go to `http://127.0.0.1:8000/docs` and send a message via one of the `/produce/message/...` endpoints.
- Go to `http://127.0.0.1:8001/docs` and hit `GET /trigger` to start listening.
- Watch the consumer's terminal — your message should print out as it's picked up from Kafka.
- Hit `GET /stop-trigger` when you're done.

## What I learned building this

This was my first hands-on project with Kafka, and most of the real learning happened in debugging, not writing the initial code:

- **Docker image versioning matters.** Pinning Kafka's image to `latest` pulled a newer version that defaults to KRaft mode, which broke my Zookeeper-based config entirely. Pinning to a specific stable version (`7.5.0`) fixed it.
- **`BackgroundTasks` vs. synchronous responses** — I explored four different ways to structure the producer's send endpoint, trading off response speed against whether the client gets confirmation that the Kafka send actually succeeded.
- **`asyncio.Event()` and `asyncio.create_task()`** — used in the consumer to run a continuous polling loop in the background without blocking the FastAPI server from responding to other requests.
- A lot of very human debugging: typos (`cliet_id`, `messege`), double-serialization bugs, an empty file that looked fine in my editor but was actually blank on disk, two conflicting virtual environments, and a stubborn port-8000 conflict.

## Notes

- This is a learning project, not a production setup — no authentication, error retries, or offset management beyond Kafka's defaults are implemented.
- Requires Docker Desktop running locally.
