
import json
import os

from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata
from sqlalchemy import create_engine, text


# --------------------------------------------------
# PostgreSQL connection
# --------------------------------------------------

DATABASE_URL = os.getenv("DATABASE_URL")

if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL environment variable is missing")

engine = create_engine(DATABASE_URL)


# --------------------------------------------------
# Kafka connection
# --------------------------------------------------

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "kafka:29092")

consumer = KafkaConsumer(
    "orders",
    bootstrap_servers=KAFKA_SERVER,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id="inventory-consumer-group",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)


# --------------------------------------------------
# Process an order
# --------------------------------------------------

def process_order(order_event):

    # Validate incoming event
    if not isinstance(order_event, dict):
        print("Invalid event: expected a JSON object.", flush=True)
        return False

    order_id = order_event.get("order_id")
    product = order_event.get("product")
    quantity = order_event.get("quantity")

    if (
        type(order_id) is not int
        or order_id <= 0
        or not isinstance(product, str)
        or not product.strip()
        or type(quantity) is not int
        or quantity <= 0
    ):
        print("Invalid order event.", flush=True)
        return False

    try:

        # Start PostgreSQL transaction
        with engine.begin() as connection:

            # Register the order only once
            result = connection.execute(
                text("""
                    INSERT INTO processed_orders (order_id)
                    VALUES (:order_id)
                    ON CONFLICT (order_id) DO NOTHING
                    RETURNING order_id
                """),
                {"order_id": order_id}
            )

            # Duplicate event: already handled
            if result.fetchone() is None:
                print(
                    f"Order {order_id} already processed. Skipping.",
                    flush=True
                )
                return True

            # Lock inventory row
            result = connection.execute(
                text("""
                    SELECT stock
                    FROM inventory
                    WHERE product = :product
                    FOR UPDATE
                """),
                {"product": product}
            )

            row = result.fetchone()

            # Handle unknown product as a business rejection
            if row is None:
                print(
                    f"Order {order_id} rejected: "
                    f"Product {product} not found.",
                    flush=True
                )

            else:
                available_stock = row[0]

                # Handle insufficient stock as a business rejection
                if available_stock < quantity:
                    print(
                        f"Order {order_id} rejected: insufficient stock. "
                        f"Available: {available_stock}",
                        flush=True
                    )

                else:
                    # Calculate and update inventory
                    new_stock = available_stock - quantity

                    connection.execute(
                        text("""
                            UPDATE inventory
                            SET stock = :stock
                            WHERE product = :product
                        """),
                        {
                            "stock": new_stock,
                            "product": product
                        }
                    )

                    print(
                        f"Order {order_id} processed successfully!",
                        flush=True
                    )
                    print(f"Product: {product}", flush=True)
                    print(f"Quantity: {quantity}", flush=True)
                    print(f"Remaining stock: {new_stock}", flush=True)

        # Transaction has committed successfully
        return True

    except Exception as error:

        # Technical/database failure
        print(
            f"Processing failed for order {order_id}: {error}",
            flush=True
        )

        return False


# --------------------------------------------------
# Kafka consumer loop
# --------------------------------------------------

print(
    "Order Consumer started. Waiting for events...",
    flush=True
)

for message in consumer:

    order_event = message.value

    order_id = (
        order_event.get("order_id")
        if isinstance(order_event, dict)
        else None
    )

    print("\nNew order event received!", flush=True)
    print(f"Order ID: {order_id}", flush=True)

    # Process event in PostgreSQL
    succeeded = process_order(order_event)

    if succeeded:

        # Commit the exact message offset only after
        # PostgreSQL processing has completed.
        topic_partition = TopicPartition(
            message.topic,
            message.partition
        )

        consumer.commit({
            topic_partition: OffsetAndMetadata(
                message.offset + 1,
                ""
            )
        })

        print(
            f"Offset committed for order {order_id}",
            flush=True
        )

    else:

        # Do not commit failed messages.
        # Stop the consumer so it cannot commit past
        # the failed event.
        print(
            f"Processing failed for order {order_id}. "
            "Offset not committed.",
            flush=True
        )

        raise RuntimeError("Order processing failed")

