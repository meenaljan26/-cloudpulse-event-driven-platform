
import os
import json
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import (
    create_engine,
    text,
    MetaData,
    Table,
    Column,
    Integer,
    String,
    DateTime,
    func
)
from kafka import KafkaProducer


# PostgreSQL connection
DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL environment variable is missing")

engine = create_engine(DATABASE_URL)


# Kafka connection
KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka:29092")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)


# Database table definition
metadata = MetaData()

orders = Table(
    "orders",
    metadata,

    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("product", String(100), nullable=False),
    Column("quantity", Integer, nullable=False),
    Column("status", String(50), nullable=False, default="pending"),
    Column("created_at", DateTime(timezone=True), server_default=func.now())
)

# Create the table if it does not exist
import time
from sqlalchemy.exc import OperationalError

for attempt in range(10):
    try:
        metadata.create_all(engine)
        break
    except OperationalError:
        if attempt == 9:
            raise
        print("Database not ready, retrying...", flush=True)
        time.sleep(3)


# FastAPI application
app = FastAPI(
    title="CloudPulse Order Service",
    description="An event-driven order processing platform",
    version="1.0.0"
)


# Order request model
class OrderCreate(BaseModel):
    product: str = Field(min_length=1, max_length=100)
    quantity: int = Field(gt=0)


# Home endpoint
@app.get("/")
def home():
    return {
        "message": "Welcome to CloudPulse!",
        "service": "Order Service",
        "status": "running"
    }


# Application health endpoint
@app.get("/health")
def health():
    return {
        "service": "order-service",
        "status": "healthy",
        "timestamp": datetime.now(timezone.utc).isoformat()
    }


# Database health endpoint
@app.get("/db-health")
def database_health():
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        return {
            "database": "connected",
            "status": "healthy"
        }

    except Exception as error:
        return {
            "database": "disconnected",
            "status": "unhealthy",
            "error": str(error)
        }


# Create a new order
@app.post("/orders")
def create_order(order: OrderCreate):

    try:
        with engine.begin() as connection:

            result = connection.execute(
                orders.insert().values(
                    product=order.product,
                    quantity=order.quantity,
                    status="pending"
                ).returning(
                    orders.c.id,
                    orders.c.product,
                    orders.c.quantity,
                    orders.c.status,
                    orders.c.created_at
                )
            )

            new_order = result.mappings().one()

        # Publish order-created event to Kafka
        order_event = {
            "event": "OrderCreated",
            "order_id": new_order["id"],
            "product": new_order["product"],
            "quantity": new_order["quantity"],
            "status": new_order["status"]
        }

        producer.send("orders", order_event)
        producer.flush()

        return dict(new_order)

    except Exception as error:
        raise HTTPException(
            status_code=500,
            detail=str(error)
        )


# Get all orders
@app.get("/orders")
def get_orders():

    with engine.connect() as connection:
        result = connection.execute(
            orders.select().order_by(orders.c.id)
        )

        order_list = [dict(row) for row in result.mappings()]

    return {
        "orders": order_list,
        "total": len(order_list)
    }

