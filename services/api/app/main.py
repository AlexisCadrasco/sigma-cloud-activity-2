from fastapi import FastAPI, Response
from prometheus_client import (
    Counter,
    Histogram,
    generate_latest,
    CONTENT_TYPE_LATEST,
)
from pydantic import BaseModel


app = FastAPI(
    title="SIGMA Cloud - Serverless API",
    version="1.0.0",
    description=(
        "API de entrada para el flujo Serverless "
        "y Event-Driven de SIGMA Cloud."
    ),
)


REQUEST_COUNT = Counter(
    "sigma_api_requests_total",
    "Total de solicitudes recibidas por la API.",
    ["method", "endpoint", "status"],
)

REQUEST_LATENCY = Histogram(
    "sigma_api_request_duration_seconds",
    "Duración de las solicitudes de la API.",
    ["method", "endpoint"],
)


class NotificationRequest(BaseModel):
    recipient: str
    message: str
    type: str = "notification"


@app.get("/health")
def health():
    return {
        "status": "ok",
        "service": "sigma-api",
    }


@app.get("/metrics")
def metrics():
    return Response(
        generate_latest(),
        media_type=CONTENT_TYPE_LATEST,
    )


@app.post("/api/v1/notifications", status_code=202)
def create_notification(request: NotificationRequest):
    with REQUEST_LATENCY.labels(
        "POST",
        "/api/v1/notifications",
    ).time():

        REQUEST_COUNT.labels(
            "POST",
            "/api/v1/notifications",
            "202",
        ).inc()

        return {
            "status": "accepted",
            "message": (
                "Notification accepted "
                "for asynchronous processing."
            ),
            "data": request.model_dump(),
        }