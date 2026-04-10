"""
Configuration for queue connector

Switch between Kafka, Azure, and RabbitMQ by changing the 'type' field
"""

# Kafka Configuration
KAFKA_CONFIG = {
    "type": "kafka",
    "bootstrap_servers": "localhost:9092"
}

# Azure Service Bus Configuration
AZURE_CONFIG = {
    "type": "azure",
    "connection_string": "Endpoint=sb://novintix-queue-demo.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=pIJ4zyV0e6L9ro+3nw6PRmhiBbaVkoIVF+ASbBERiII=",
    "queue_name": "test_event"
}

# RabbitMQ Configuration
RABBITMQ_CONFIG = {
    "type": "rabbitmq",
    "host": "localhost",
    "port": 5672,
    "username": "guest",
    "password": "guest"
}

# Active configuration - change this to switch between queues
config = RABBITMQ_CONFIG

# To use Azure:
# config = AZURE_CONFIG

# To use RabbitMQ:
# config = RABBITMQ_CONFIG
