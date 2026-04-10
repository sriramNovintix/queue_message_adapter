import json
import time
from typing import Callable, Dict, Any, Optional
import pika
from ..base import QueueConnector


class RabbitMQConnector(QueueConnector):
    """RabbitMQ implementation of QueueConnector"""
    
    def __init__(self, host: str = "localhost", port: int = 5672, username: str = "guest", password: str = "guest"):
        self.host = host
        self.port = port
        self.username = username
        self.password = password
        self.credentials = pika.PlainCredentials(self.username, self.password)
        
        # Test connection to handle RabbitMQ startup delay
        max_retries = 5
        for attempt in range(max_retries):
            try:
                test_conn = pika.BlockingConnection(
                    pika.ConnectionParameters(
                        host=self.host,
                        port=self.port,
                        credentials=self.credentials
                    )
                )
                test_conn.close()
                print(f"[RabbitMQ] Connected to {self.host}:{self.port}")
                break
            except Exception as e:
                if attempt < max_retries - 1:
                    print(f"[RabbitMQ] Waiting for broker... (attempt {attempt + 1}/{max_retries})")
                    time.sleep(3)
                else:
                    raise Exception(f"RabbitMQ broker not available: {e}")
        
        # Separate connections for publisher and subscriber
        self.publisher_connection = None
        self.publisher_channel = None
        self.subscriber_connection = None
        self.subscriber_channel = None
    
    def publish(self, channel: str, message: Dict[str, Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """Publish message to RabbitMQ queue"""
        # Create publisher connection if not exists
        if not self.publisher_connection or self.publisher_connection.is_closed:
            self.publisher_connection = pika.BlockingConnection(
                pika.ConnectionParameters(
                    host=self.host,
                    port=self.port,
                    credentials=self.credentials
                )
            )
            self.publisher_channel = self.publisher_connection.channel()
        
        # Declare queue (idempotent - creates if doesn't exist)
        self.publisher_channel.queue_declare(queue=channel, durable=True)
        
        message_body = json.dumps(message)
        self.publisher_channel.basic_publish(
            exchange='',
            routing_key=channel,
            body=message_body,
            properties=pika.BasicProperties(
                delivery_mode=2,  # Make message persistent
            )
        )
        print(f"[RabbitMQ] Published to '{channel}': {message}")
    
    def subscribe(self, channel: str, handler: Callable[[Dict[str, Any]], None], stop_event=None) -> None:
        """Subscribe to RabbitMQ queue and process messages"""
        # Create subscriber connection
        self.subscriber_connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=self.host,
                port=self.port,
                credentials=self.credentials
            )
        )
        self.subscriber_channel = self.subscriber_connection.channel()
        
        # Declare queue (idempotent)
        self.subscriber_channel.queue_declare(queue=channel, durable=True)
        
        def callback(ch, method, properties, body):
            message = json.loads(body.decode('utf-8'))
            print(f"[RabbitMQ] Received from '{channel}': {message}")
            handler(message)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        
        self.subscriber_channel.basic_qos(prefetch_count=1)
        self.subscriber_channel.basic_consume(queue=channel, on_message_callback=callback)
        
        print(f"[RabbitMQ] Subscribed to '{channel}', waiting for messages...")
        
        # Start consuming with stop_event support
        try:
            while not (stop_event and stop_event.is_set()):
                self.subscriber_connection.process_data_events(time_limit=1)
        except KeyboardInterrupt:
            pass
        finally:
            if self.subscriber_connection and not self.subscriber_connection.is_closed:
                self.subscriber_connection.close()
    
    def close(self) -> None:
        """Close RabbitMQ connections"""
        if self.publisher_connection and not self.publisher_connection.is_closed:
            self.publisher_connection.close()
        if self.subscriber_connection and not self.subscriber_connection.is_closed:
            self.subscriber_connection.close()
        print("[RabbitMQ] Connections closed")
