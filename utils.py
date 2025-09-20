
# utils.py
import logging
from kafka.errors import KafkaError
from connection.kafkaConnection import KafkaConnection
from logger_config import setup_logging

setup_logging()
logger = logging.getLogger("utils")


def send_to_kafka(topic, value, key=None):
    try:
        kafka = KafkaConnection()
        producer = kafka.get_producer()

        # Chuyển key thành bytes nếu có
        key_bytes = key.encode('utf-8') if key else None
        future = producer.send(topic, value=value, key=key_bytes)
        record_metadata = future.get(timeout=10)
        logger.info(f"Đã đẩy dữ liệu lên Kafka topic '{topic}', partition {record_metadata.partition}")

        producer.flush()
        return True
    except KafkaError as e:
        logger.error(f"Lỗi gửi dữ liệu lên Kafka: {e}")
        return False