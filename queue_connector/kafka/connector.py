import json
import time
from typing import Callable, Dict, Any, Optional
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
from ..base import QueueConnector


class KafkaConnector(QueueConnector):
    """Kafka implementation of QueueConnector"""
    
    def __init__(self, bootstrap_servers: str = "localhost:9092"):
        self.bootstrap_servers = bootstrap_servers
        
        # Retry connection to handle Kafka startup delay
        max_retries = 5
        for attempt in range(max_retries):
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=self.bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                    request_timeout_ms=10000,
                    max_block_ms=10000
                )
                print(f"[Kafka] Connected to {self.bootstrap_servers}")
                break
            except NoBrokersAvailable:
                if attempt < max_retries - 1:
                    print(f"[Kafka] Waiting for broker... (attempt {attempt + 1}/{max_retries})")
                    time.sleep(3)
                else:
                    raise Exception("Kafka broker not available. Make sure Kafka is running: docker-compose up -d")
        
        self.consumers = {}
    
    def publish(self, channel: str, message: Dict[str, Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """Publish message to Kafka topic"""
        self.producer.send(channel, value=message)
        self.producer.flush()
        print(f"[Kafka] Published to '{channel}': {message}")
    
    def subscribe(self, channel: str, handler: Callable[[Dict[str, Any]], None], stop_event=None) -> None:
        """Subscribe to Kafka topic and process messages"""
        consumer = KafkaConsumer(
            channel,
            bootstrap_servers=self.bootstrap_servers,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='earliest',
            group_id='queue_connector_group',
            consumer_timeout_ms=1000
        )
        self.consumers[channel] = consumer
        
        print(f"[Kafka] Subscribed to '{channel}', waiting for messages...")
        try:
            while not (stop_event and stop_event.is_set()):
                for message in consumer:
                    print(f"[Kafka] Received from '{channel}': {message.value}")
                    handler(message.value)
                    if stop_event and stop_event.is_set():
                        break
        finally:
            consumer.close()
    
    def close(self) -> None:
        """Close Kafka connections"""
        if self.producer:
            self.producer.close()
        for consumer in self.consumers.values():
            consumer.close()
