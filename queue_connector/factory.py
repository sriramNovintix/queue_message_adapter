from typing import Dict, Any
from .base import QueueConnector
from .kafka import KafkaConnector
from .azure import AzureServiceBusConnector
from .rabbitmq import RabbitMQConnector


def get_queue_connector(config: Dict[str, Any]) -> QueueConnector:
    """
    Factory function to create appropriate queue connector based on config
    
    Args:
        config: Configuration dictionary with 'type' key
        
    Returns:
        QueueConnector instance
        
    Raises:
        ValueError: If queue type is not supported
    """
    queue_type = config.get("type")
    
    if queue_type == "kafka":
        bootstrap_servers = config.get("bootstrap_servers", "localhost:9092")
        return KafkaConnector(bootstrap_servers=bootstrap_servers)
    
    elif queue_type == "azure":
        connection_string = config.get("connection_string")
        if not connection_string:
            raise ValueError("Azure Service Bus requires 'connection_string' in config")
        return AzureServiceBusConnector(connection_string=connection_string)
    
    elif queue_type == "rabbitmq":
        host = config.get("host", "localhost")
        port = config.get("port", 5672)
        username = config.get("username", "guest")
        password = config.get("password", "guest")
        return RabbitMQConnector(host=host, port=port, username=username, password=password)
    
    else:
        raise ValueError(f"Unsupported queue type: {queue_type}")
