import os

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from pymongo import MongoClient
from pymongo.errors import PyMongoError

app = FastAPI()

@app.get("/health/mongodb", responses={503: {"description": "MongoDB unavailable"}})
def mongodb_health():
    uri = os.getenv("MONGO_URI") or "mongodb://127.0.0.1:27017/music"
    try:
        with MongoClient(uri, timeoutMS=2000) as client:
            client.admin.command("ping")
    except PyMongoError:
        return JSONResponse(status_code=503, content={"mongodb": "unavailable"})
    return {"mongodb": "connected"}
