"""Async Kafka clients shared by relay and moderation worker."""
import json
import os
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer

KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', 'localhost:9092')
REQUEST_TOPIC = 'moderation.requests'
DLQ_TOPIC = 'moderation.requests.dlq'


def new_producer():
    return AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda x: x.encode('utf-8'),
        value_serializer=lambda x: json.dumps(x, ensure_ascii=False).encode('utf-8'),
        acks='all', enable_idempotence=True,
    )


def new_consumer():
    return AIOKafkaConsumer(
        REQUEST_TOPIC, bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id='moderation-worker', enable_auto_commit=False,
        auto_offset_reset='earliest',
    )
