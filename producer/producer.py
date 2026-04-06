"""
Transaction Producer
Generates realistic fake financial transactions and sends to Kafka.
"""
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from faker import Faker
from kafka import KafkaProducer
from schemas import Transaction, TransactionStatus

fake = Faker("pt_BR")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
TRANSACTIONS_PER_SECOND = float(os.getenv("TRANSACTIONS_PER_SECOND", "5"))

MERCHANTS = [
    ("AMZN_BR", "Amazon Brasil", "e-commerce"),
    ("IFOOD_001", "iFood", "food_delivery"),
    ("MAGALU_01", "Magazine Luiza", "retail"),
    ("NETFLX_BR", "Netflix Brasil", "streaming"),
    ("UBER_BR01", "Uber", "transportation"),
    ("RAPPI_BR1", "Rappi", "food_delivery"),
    ("MERCADO01", "Mercado Livre", "e-commerce"),
    ("NUBANK_01", "Nubank Store", "fintech"),
    ("CASAS_001", "Casas Bahia", "retail"),
    ("STEAM_BR1", "Steam", "gaming"),
]

COUNTRIES_WEIGHTS = {
    "BR": 0.85, "US": 0.04, "AR": 0.03, "PT": 0.02,
    "CN": 0.02, "NG": 0.01, "RU": 0.01, "VE": 0.02,
}

AMOUNT_BY_CATEGORY = {
    "e-commerce":     (20, 1500),
    "food_delivery":  (15, 200),
    "retail":         (50, 3000),
    "streaming":      (15, 60),
    "transportation": (5, 150),
    "fintech":        (10, 5000),
    "gaming":         (5, 400),
}


def generate_transaction(fraud_probability: float = 0.02) -> Transaction:
    merchant_id, merchant_name, category = random.choice(MERCHANTS)
    country = random.choices(
        list(COUNTRIES_WEIGHTS.keys()),
        weights=list(COUNTRIES_WEIGHTS.values()),
    )[0]

    min_amount, max_amount = AMOUNT_BY_CATEGORY.get(category, (10, 500))

    is_fraud_attempt = random.random() < fraud_probability
    if is_fraud_attempt:
        amount = round(random.uniform(max_amount * 0.9, max_amount * 3), 2)
        country = random.choice(["NG", "RU", "CN", "VE"])
    else:
        amount = round(random.uniform(min_amount, max_amount), 2)

    return Transaction(
        transaction_id=str(uuid.uuid4()),
        user_id=f"user_{random.randint(1000, 99999):05d}",
        amount=amount,
        merchant_id=merchant_id,
        merchant_name=merchant_name,
        merchant_category=category,
        country=country,
        city=fake.city(),
        card_last_four=str(random.randint(1000, 9999)),
        timestamp=datetime.now(timezone.utc),
        is_international=(country != "BR"),
        device_type=random.choice(["mobile", "desktop", "tablet"]),
        ip_address=fake.ipv4(),
    )


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all",
        retries=3,
    )


def main():
    print(f"Starting producer -> topic: {KAFKA_TOPIC} @ {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Rate: {TRANSACTIONS_PER_SECOND} tx/s")
    producer = create_producer()
    interval = 1.0 / TRANSACTIONS_PER_SECOND
    count = 0

    try:
        while True:
            tx = generate_transaction()
            payload = tx.model_dump(mode="json")
            producer.send(KAFKA_TOPIC, key=tx.user_id, value=payload)
            count += 1
            if count % 100 == 0:
                print(f"[{datetime.now().isoformat()}] Sent {count} transactions")
            time.sleep(interval)
    except KeyboardInterrupt:
        print(f"\nStopped. Total sent: {count}")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
