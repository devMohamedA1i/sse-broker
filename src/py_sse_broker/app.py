"""FastAPI SSE endpoints backed by Broker."""

from __future__ import annotations

import asyncio

from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from .core import Broker


class PublishRequest(BaseModel):
    event: str = "message"
    data: str


def format_heartbeat():
    return b": heartbeat\n\n"


def create_app(broker=None, heartbeat_seconds=15.0):
    broker = broker or Broker()
    app = FastAPI(title="py-sse-broker", version="0.1.0")
    app.state.broker = broker
    app.state.heartbeat_seconds = float(heartbeat_seconds)

    @app.get("/health")
    async def health():
        return {"status": "ok", "subscribers": broker.subscriber_count}

    @app.post("/publish")
    async def publish(payload: PublishRequest):
        try:
            event = await broker.publish(payload.event, payload.data)
        except ValueError as exc:
            from fastapi import HTTPException

            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return {"id": event.id, "event": event.event}

    @app.get("/events")
    async def events(request: Request, last_event_id: str | None = None):
        header_value = request.headers.get("last-event-id")
        start_id = last_event_id if last_event_id is not None else header_value
        try:
            queue, replay = broker.subscribe(start_id)
        except ValueError as exc:
            from fastapi import HTTPException

            raise HTTPException(status_code=400, detail=str(exc)) from exc

        async def stream():
            try:
                for event in replay:
                    yield event.encode()
                while not await request.is_disconnected():
                    try:
                        event = await asyncio.wait_for(
                            queue.get(), timeout=app.state.heartbeat_seconds
                        )
                        yield event.encode()
                    except TimeoutError:
                        yield format_heartbeat()
            finally:
                broker.unsubscribe(queue)

        return StreamingResponse(
            stream(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    return app
