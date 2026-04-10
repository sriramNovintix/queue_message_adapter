import json
from typing import Callable, Dict, Any, Optional
from azure.servicebus import ServiceBusClient, ServiceBusMessage
from ..base import QueueConnector


class AzureServiceBusConnector(QueueConnector):
    """Azure Service Bus implementation of QueueConnector"""
    
    def __init__(self, connection_string: str):
        self.connection_string = connection_string
        self.client = ServiceBusClient.from_connection_string(self.connection_string)
    
    def publish(self, channel: str, message: Dict[str, Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """Send message to Azure Service Bus queue"""
        with self.client.get_queue_sender(queue_name=channel) as sender:
            message_body = json.dumps(message)
            sb_message = ServiceBusMessage(message_body)
            sender.send_messages(sb_message)
            print(f"[Azure] Published to '{channel}': {message}")
    
    def subscribe(self, channel: str, handler: Callable[[Dict[str, Any]], None], stop_event=None) -> None:
        """Receive messages from Azure Service Bus queue"""
        with self.client.get_queue_receiver(queue_name=channel, max_wait_time=5) as receiver:
            print(f"[Azure] Subscribed to '{channel}', waiting for messages...")
            while not (stop_event and stop_event.is_set()):
                received_msgs = receiver.receive_messages(max_message_count=10, max_wait_time=5)
                for msg in received_msgs:
                    message_body = json.loads(str(msg))
                    print(f"[Azure] Received from '{channel}': {message_body}")
                    handler(message_body)
                    receiver.complete_message(msg)
                    if stop_event and stop_event.is_set():
                        break
    
    def close(self) -> None:
        """Close Azure Service Bus connection"""
        if self.client:
            self.client.close()
