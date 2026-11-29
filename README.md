# Trendstream

Trendstream is a real-time social-event ingestion API with Kafka-backed event
publishing and rolling hashtag trend analytics.

## Run locally

Use Python 3.10 or newer and start a Kafka broker. Install the project and run
the API:

```sh
python -m pip install -r requirements.txt
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m uvicorn app.main:app --reload
```

Set `KAFKA_TOPIC` to override the default `social-events` topic. The producer
connects when the first event is submitted, so the health endpoint can be used
without a running broker.

Submit an event with `POST /events`:

```json
{
  "platform": "example",
  "author_id": "account-123",
  "text": "A post about #technology",
  "engagement_count": 42
}
```

Accepted events are published to Kafka before they are included in the
in-process rolling trend window. `GET /trends` ranks hashtags from the previous
hour by mention volume, engagement, and recency. `GET /health` reports API
availability. The trend window is instance-local; Kafka is the durable event
stream for downstream consumers.

Run the API tests with:

```sh
python -m pip install -r requirements-dev.txt
python -m pytest
```
