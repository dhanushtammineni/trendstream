from fastapi.testclient import TestClient

from app.main import SocialEvent, create_app


class RecordingPublisher:
    def __init__(self) -> None:
        self.events: list[SocialEvent] = []

    async def publish(self, event: SocialEvent) -> None:
        self.events.append(event)

    async def close(self) -> None:
        pass


class FailingPublisher(RecordingPublisher):
    async def publish(self, event: SocialEvent) -> None:
        raise RuntimeError("broker unavailable")


def test_ingestion_publishes_and_updates_trends() -> None:
    publisher = RecordingPublisher()
    with TestClient(create_app(publisher)) as client:
        response = client.post(
            "/events",
            json={
                "platform": "example",
                "author_id": "user-1",
                "text": "Breaking news about #AI and #AI",
                "engagement_count": 12,
            },
        )

        assert response.status_code == 202
        assert response.json()["status"] == "accepted"
        assert len(publisher.events) == 1

        trends = client.get("/trends").json()
        assert trends[0]["hashtag"] == "ai"
        assert trends[0]["mentions"] == 1
        assert trends[0]["engagement"] == 12


def test_failed_publish_does_not_update_trends() -> None:
    with TestClient(create_app(FailingPublisher())) as client:
        response = client.post(
            "/events",
            json={
                "platform": "example",
                "author_id": "user-1",
                "text": "A post about #trends",
            },
        )

        assert response.status_code == 503
        assert client.get("/trends").json() == []


def test_health_endpoint() -> None:
    with TestClient(create_app(RecordingPublisher())) as client:
        assert client.get("/health").json() == {"status": "ok"}
