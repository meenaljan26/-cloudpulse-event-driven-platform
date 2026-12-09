
from fastapi import FastAPI
from datetime import datetime, timezone

app = FastAPI(
    title="CloudPulse Order Service",
    description="An event-driven order processing platform",
    version="1.0.0"
)


@app.get("/")
def home():
    return {
        "message": "Welcome to CloudPulse!",
        "service": "Order Service",
        "status": "running"
    }


@app.get("/health")
def health():
    return {
        "service": "order-service",
        "status": "healthy",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }


@app.get("/orders")
def get_orders():
    return {
        "orders": [],
        "total": 0
    }

