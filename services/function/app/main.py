from datetime import datetime, timezone
from uuid import uuid4

from fastapi import FastAPI, Response
from prometheus_client import (
    Counter,
    Histogram,
    generate_latest,
    CONTENT_TYPE_LATEST,
)
from pydantic import BaseModel


app = FastAPI(
    title="SIGMA Cloud - Serverless Function",
    version="1.0.0",
    description=(
        "FaaS responsable de generar eventos "
        "para el procesamiento asíncrono."
    ),
)


INVOCATION_COUNT = Counter(
    "sigma_function_invocations_total",
    "Total de invocaciones de la función.",
    ["event_type", "status"],
)

INVOCATION_LATENCY = Histogram(
    "sigma_function_invocation_duration_seconds",
    "Duración de las invocaciones de la función.",
    ["event_type"],
)


class NotificationRequest(BaseModel):
    recipient: str
    message: str
    type: str = "notification"


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "sigma-function",
    }


@app.get("/metrics")
def metrics():
    return Response(
        generate_latest(),
        media_type=CONTENT_TYPE_LATEST,
    )


@app.post("/invoke", status_code=202)
def invoke(request: NotificationRequest):

    with INVOCATION_LATENCY.labels(
        request.type
    ).time():

        event = {
            "event_id": str(uuid4()),
            "event_type": "notification.created",
            "occurred_at": datetime.now(
                timezone.utc
            ).isoformat(),
            "data": request.model_dump(),
        }

        INVOCATION_COUNT.labels(
            "notification.created",
            "accepted",
        ).inc()

        return {
            "status": "accepted",
            "event": event,
        }