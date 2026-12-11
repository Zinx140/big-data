import json
import os
from concurrent.futures import Future
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path as FilePath
from time import monotonic
from typing import Annotated
from uuid import uuid4

from confluent_kafka import KafkaException, Producer
from fastapi import FastAPI, HTTPException, Path, Request, status
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, StringConstraints
from pymongo import MongoClient
from pymongo.errors import PyMongoError

MONGO_URI = os.getenv("MONGO_URI") or "mongodb://127.0.0.1:27017/music"
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "music.listening.raw")
NonEmptyId = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]

class PlayRequest(BaseModel):
    user_id: NonEmptyId
    track_id: NonEmptyId

@asynccontextmanager
async def lifespan(app: FastAPI):
    with MongoClient(MONGO_URI, timeoutMS=2000, tz_aware=True) as client:
        app.state.mongo = client
        app.state.producer = Producer({
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
            "enable.idempotence": True,
            "message.timeout.ms": 5000,
        })
        yield


app = FastAPI(lifespan=lifespan)


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(FilePath(__file__).parents[2] / "index.html", media_type="text/html")


@app.get("/health/mongodb", responses={503: {"description": "MongoDB unavailable"}})
def mongodb_health(request: Request):
    try:
        request.app.state.mongo.admin.command("ping")
    except PyMongoError:
        return JSONResponse(status_code=503, content={"mongodb": "unavailable"})
    return {"mongodb": "connected"}


def rerank_recommendations(recommendations, played_track_ids):
    if not played_track_ids:
        return recommendations

    played = {track_id: position for position, track_id in enumerate(played_track_ids)}
    unplayed_tracks = [item for item in recommendations if item["track_id"] not in played]
    played_tracks = sorted(
        (item for item in recommendations if item["track_id"] in played),
        key=lambda item: played[item["track_id"]],
    )
    lowest_score = min(item["score"] for item in recommendations)
    demoted = [
        {**item, "score": lowest_score - position}
        for position, item in enumerate(played_tracks, start=1)
    ]
    return [
        {**item, "rank": rank}
        for rank, item in enumerate(unplayed_tracks + demoted, start=1)
    ]


@app.get("/recommendations/{user_id}")
def get_recommendations(user_id: Annotated[NonEmptyId, Path()], request: Request):
    db = request.app.state.mongo.get_default_database()
    try:
        document = db.recommendations.find_one({"_id": user_id})
        if document is None:
            raise HTTPException(status_code=404, detail="Recommendations not found")

        recommendations = document["recommendations"]
        track_ids = [item["track_id"] for item in recommendations]
        catalog = {}
        for track in db.musics.find({"_id": {"$in": track_ids}}, {"track_id": 0}):
            catalog[track.pop("_id")] = track

        played = list(db.histories.aggregate([
            {"$match": {
                "user_id": user_id,
                "track_id": {"$in": track_ids},
                "created_at": {"$gte": document["updated_at"]},
                "kafka_offset": {"$exists": True},
            }},
            {"$sort": {"created_at": -1, "kafka_offset": -1, "_id": -1}},
            {"$group": {
                "_id": "$track_id",
                "last_play": {"$first": "$created_at"},
                "offset": {"$first": "$kafka_offset"},
            }},
            {"$sort": {"last_play": 1, "offset": 1, "_id": 1}},
        ]))
    except PyMongoError as error:
        raise HTTPException(status_code=503, detail="MongoDB unavailable") from error

    document["user_id"] = document.pop("_id")
    ranked = rerank_recommendations(recommendations, [item["_id"] for item in played])
    document["recommendations"] = [
        {**item, "track": catalog.get(item["track_id"])} for item in ranked
    ]
    return document


@app.post("/plays", status_code=status.HTTP_202_ACCEPTED)
def record_play(play: PlayRequest, request: Request):
    event_id = str(uuid4())
    event = {
        "event_id": event_id,
        "user_id": play.user_id,
        "track_id": play.track_id,
        "created_at_ms": int(datetime.now(timezone.utc).timestamp() * 1000),
    }
    producer = request.app.state.producer
    delivery = Future()
    try:
        producer.produce(
            KAFKA_TOPIC,
            key=play.user_id.encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            on_delivery=lambda error, _: delivery.set_result(error),
        )
        deadline = monotonic() + 6
        while not delivery.done() and monotonic() < deadline:
            producer.poll(0.1)
        if not delivery.done() or delivery.result() is not None:
            raise HTTPException(status_code=503, detail="Kafka did not confirm the play")
    except (BufferError, KafkaException) as error:
        raise HTTPException(status_code=503, detail="Kafka unavailable") from error

    return {"event_id": event_id}
