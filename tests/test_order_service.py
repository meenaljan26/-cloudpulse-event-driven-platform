import os, sys
from unittest.mock import patch

os.environ["DATABASE_URL"] = "sqlite:///./test.db"
sys.path.insert(0, "services/order-service")

with patch("kafka.KafkaProducer"):   # no real Kafka needed
    import main

from fastapi.testclient import TestClient
client = TestClient(main.app)

def test_health():
    assert client.get("/health").json()["status"] == "healthy"

def test_create_order():
    r = client.post("/orders", json={"product": "Laptop", "quantity": 1})
    assert r.status_code == 200
    main.producer.send.assert_called()

def test_zero_quantity_rejected():
    r = client.post("/orders", json={"product": "Laptop", "quantity": 0})
    assert r.status_code == 422
