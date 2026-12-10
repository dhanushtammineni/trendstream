"""Local WebSocket fixture for the Compose smoke test."""
import asyncio
import json
import time
from urllib.parse import parse_qs, urlsplit

RAIL = "Book a sleeper berth on the overnight railway to arrive downtown tomorrow."
GARDEN = "Plant tomato seedlings in large balcony containers and water the soil."
POST_COUNT = 16


async def main():
    from websockets.asyncio.server import serve

    start = time.time_ns() // 1000 - 1_000_000

    async def stream(socket):
        request = urlsplit(socket.request.path)
        if request.path == "/health":
            return
        query = parse_qs(request.query)
        print(f"subscription cursor={query.get('cursor', ['live'])[0]}", flush=True)
        assert query["wantedCollections"] == ["app.bsky.feed.post"]
        for index in range(POST_COUNT):
            await socket.send(json.dumps({
                "kind": "commit", "did": f"did:plc:compose{index}", "time_us": start + index,
                "commit": {
                    "operation": "create", "collection": "app.bsky.feed.post", "rkey": str(index),
                    "record": {"text": RAIL if index < 8 else GARDEN, "langs": ["en"]},
                },
            }))
        await socket.send("{")
        await socket.wait_closed()

    async with serve(stream, "0.0.0.0", 8765) as server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
