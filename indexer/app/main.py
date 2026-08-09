import logging

from fastapi import FastAPI

logging.basicConfig(level=logging.INFO)

app = FastAPI(title="indexer")


@app.get("/health")
async def health() -> dict:
    # TODO(DoR, шаги 5-7): вернуть реальный статус фонового консьюмера
    # (running/stopped, лаг) вместо статичного ok.
    return {"status": "ok", "consumer": "not started yet"}
