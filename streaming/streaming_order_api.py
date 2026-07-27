import json
import os
from datetime import datetime, timezone
from uuid import uuid4

from fastapi import FastAPI, HTTPException
from google.cloud import pubsub_v1
from pydantic import BaseModel, Field



PROJECT_ID = os.environ["GCP_PROJECT_ID"]
TOPIC_ID = os.getenv("ORDER_TOPIC_ID", "order-events")



publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

app = FastAPI()


class OrderRequest(BaseModel):
    order_id: str = Field(min_length=1)
    customer_id: str = Field(min_length=1)
    amount: float = Field(gt=0)
    currency: str = Field(pattern=r"^[A-Z]{3}$")


@app.post("/orders")
def create_order(order: OrderRequest) -> dict:
    now = datetime.now(timezone.utc)

    event = {
        "event_id": str(uuid4()),
        "event_type": "order.created",
        "occurred_at": now.isoformat(),
        "order": order.model_dump(),
    }

    try:
        future = publisher.publish(
            topic_path,
            json.dumps(event).encode("utf-8"),
            event_type="order.created",
            order_id=order.order_id,
        )


        message_id = future.result(timeout=5)

    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail="Order event could not be published",
        ) from exc

    return {
        "status": "accepted",
        "order_id": order.order_id,
        "event_id": event["event_id"],
        "message_id": message_id,
    }