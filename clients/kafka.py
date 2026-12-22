"""Async Kafka clients shared by relay and moderation worker."""
import json
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer

import config

REQUEST_TOPIC = 'moderation.requests'
DLQ_TOPIC = 'moderation.requests.dlq'


def encode_key(key: str | bytes) -> bytes:
    return key.encode("utf-8") if isinstance(key, str) else key


def new_producer():
    return AIOKafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        key_serializer=encode_key,
        value_serializer=lambda x: json.dumps(x).encode('utf-8'),
        acks='all', enable_idempotence=True,
    )


def new_consumer():
    return AIOKafkaConsumer(
        REQUEST_TOPIC, bootstrap_servers=config.KAFKA_BOOTSTRAP,
        group_id='moderation-worker', enable_auto_commit=False,
        auto_offset_reset='earliest',
    )
