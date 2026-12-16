"""Idempotent stand-in for an external video publishing API.

Run locally with:
    uvicorn publisher.mock_youtube:app --host 0.0.0.0 --port 8090
"""

from threading import Lock
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field


app = FastAPI(title="MediaForge Mock YouTube", version="1.0")
_lock = Lock()
_published = {}


class PublishRequest(BaseModel):
    video_id: str = Field(min_length=1, max_length=200)
    version: str = Field(min_length=1, max_length=100)
    title: str = Field(default="", max_length=500)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/publish")
def publish(
    request: PublishRequest,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
):
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(status_code=400, detail="Idempotency-Key header is required")

    key = idempotency_key.strip()
    record = {
        "idempotency_key": key,
        "video_id": request.video_id,
        "version": request.version,
        "title": request.title,
    }

    with _lock:
        previous = _published.get(key)
        if previous is not None:
            if previous != record:
                raise HTTPException(
                    status_code=409,
                    detail="Idempotency-Key was already used with a different payload",
                )
            return {"published": False, "duplicate": True, "publication": previous}

        _published[key] = record
        return {"published": True, "duplicate": False, "publication": record}


@app.get("/counts")
def counts():
    with _lock:
        items = list(_published.values())

    by_video = {}
    for item in items:
        video_id = item["video_id"]
        by_video[video_id] = by_video.get(video_id, 0) + 1

    return {
        "distinct_idempotency_keys": len(items),
        "distinct_videos": len(by_video),
        "publishes_by_video": by_video,
        "publications": items,
    }
