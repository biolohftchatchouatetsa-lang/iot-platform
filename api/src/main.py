"""API REST de consultation. Routes métier ajoutées en partie 5."""
from fastapi import FastAPI

app = FastAPI(title="IoT Platform API")


@app.get("/health")
def health():
    return {"status": "ok"}
