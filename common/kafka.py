from aiokafka import AIOKafkaProducer

from common.config import KAFKA_BOOTSTRAP_SERVERS


def create_producer() -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        enable_idempotence=True,
    )
