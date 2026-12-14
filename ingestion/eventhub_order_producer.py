"""Produce restaurant order events to Azure Event Hubs."""
import json
import os
import random
import time
from datetime import datetime, timezone
from azure.eventhub import EventData, EventHubProducerClient
from dotenv import load_dotenv

load_dotenv()

EVENTHUB_CONNECTION_STRING = os.getenv("EVENTHUB_CONNECTION_STRING", "<YOUR_EVENTHUB_SEND_CONNECTION_STRING>")
EVENTHUB_NAME = os.getenv("EVENTHUB_NAME", "orders")

ORDER_TYPES = ["dine_in", "takeaway", "delivery"]
PAYMENT_METHODS = ["cash", "card", "wallet"]
ORDER_STATUSES = ["pending", "confirmed", "preparing", "ready", "delivered"]

def generate_order(restaurants, customers, menu_by_restaurant):
    order_date = datetime.now(timezone.utc)
    restaurant_id = random.choice(restaurants)
    customer_id = random.choice(customers)

    menu_items = menu_by_restaurant[restaurant_id]
    selected_items = random.sample(menu_items, random.randint(1, min(5, len(menu_items))))

    items = []
    total_amount = 0.0
    for item in selected_items:
        quantity = random.randint(1, 3)
        subtotal = round(float(item["price"]) * quantity, 2)
        total_amount += subtotal
        items.append({
            "item_id": item["item_id"],
            "name": item["name"],
            "category": item["category"],
            "quantity": quantity,
            "unit_price": float(item["price"]),
            "subtotal": subtotal,
        })

    return {
        "order_id": f"ORD-{order_date.strftime('%Y%m%d')}-{random.randint(100000, 999999)}",
        "timestamp": order_date.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "restaurant_id": restaurant_id,
        "customer_id": customer_id,
        "order_type": random.choice(ORDER_TYPES),
        "items": items,
        "total_amount": round(total_amount, 2),
        "payment_method": random.choice(PAYMENT_METHODS),
        "order_status": random.choice(ORDER_STATUSES),
        "created_at": order_date.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
    }

def stream_to_eventhub(restaurants, customers, menu_by_restaurant, interval_seconds=1, max_orders=25):
    producer = EventHubProducerClient.from_connection_string(
        conn_str=EVENTHUB_CONNECTION_STRING,
        eventhub_name=EVENTHUB_NAME,
    )
    try:
        for i in range(1, max_orders + 1):
            order = generate_order(restaurants, customers, menu_by_restaurant)
            batch = producer.create_batch()
            batch.add(EventData(json.dumps(order)))
            producer.send_batch(batch)
            print(f"[{i}/{max_orders}] Sent {order['order_id']} | {order['restaurant_id']} | {order['total_amount']}")
            time.sleep(interval_seconds)
    finally:
        producer.close()
