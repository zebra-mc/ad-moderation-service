from contextlib import asynccontextmanager

from settings import CONSUMER_GROUP, KAFKA_BOOTSTRAP, MODERATION_TOPIC


@asynccontextmanager
async def get_producer():
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        acks="all",
        request_timeout_ms=10000,
    )
    try:
        await producer.start()
        yield producer
    finally:
        await producer.stop()


@asynccontextmanager
async def get_consumer():
    from aiokafka import AIOKafkaConsumer

    consumer = AIOKafkaConsumer(
        MODERATION_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=CONSUMER_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    try:
        await consumer.start()
        yield consumer
    finally:
        await consumer.stop()
