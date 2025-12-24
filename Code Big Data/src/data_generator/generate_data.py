# src/data_generator/generate_data.py
import json
import random
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9093',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

users = ["Fenn", "Steve", "Charlie", "David", "Eva"]
products = ["Laptop", "Phone", "Tablet", "Headphones", "Camera"]

while True:
    data = {
        "user": random.choice(users),
        "product": random.choice(products),
        "action": random.choice(["click", "buy", "add_to_cart"]),
        "price": round(random.uniform(10, 1000), 2),
        "timestamp": int(time.time())
    }
    producer.send("ecommerce_events", value=data)
    print("Sent:", data)
    time.sleep(1)
