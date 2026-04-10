# Queue Abstraction Connector Layer - Phase 1

A queue-agnostic interface that allows applications to work with multiple messaging systems without changing application code.

## Supported Queue Systems

- ✅ Apache Kafka (local via Docker)
- ✅ Azure Service Bus (cloud)
- ✅ RabbitMQ (local via Docker)
- 🔜 AWS SQS/SNS (ready to add)
- 🔜 GCP Pub/Sub (ready to add)

## Project Structure

```
.
├── queue_connector/
│   ├── __init__.py
│   ├── base.py                    # Abstract QueueConnector interface
│   ├── factory.py                 # Factory to create connectors
│   ├── kafka/
│   │   ├── __init__.py
│   │   └── connector.py           # Kafka implementation
│   └── azure/
│       ├── __init__.py
│       └── connector.py           # Azure Service Bus implementation
├── main.py                        # Demo application (queue-agnostic)
├── config.py                      # Configuration
├── requirements.txt
├── docker-compose.yml             # Kafka setup
└── README.md
```

## Quick Start

### 1. Start Local Queue Services (Kafka & RabbitMQ)

```bash
docker-compose up -d
```

Wait 30 seconds for services to fully start, then verify:

```bash
docker ps
```

You should see 4 containers: zookeeper, kafka, rabbitmq

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Run with Kafka

```bash
python main.py
```

Expected output:
```
============================================================
Using Queue Type: KAFKA
============================================================

[Kafka] Connected to localhost:9092
[Kafka] Subscribed to 'test_event', waiting for messages...

--- Publishing Messages ---

[Kafka] Published to 'test_event': {'id': '1', 'message': 'hello world'}
[Kafka] Received from 'test_event': {'id': '1', 'message': 'hello world'}
✓ Application received: {'id': '1', 'message': 'hello world'}
...
```

### 4. Switch to RabbitMQ

Edit `config.py`:
```python
config = RABBITMQ_CONFIG
```

Run the same application:
```bash
python main.py
```

You can also access RabbitMQ Management UI at: http://localhost:15672
- Username: `guest`
- Password: `guest`

### 5. Switch to Azure Service Bus

1. Get your Azure Service Bus connection string from Azure Portal
2. Create a queue named `test_event` in your Service Bus namespace
3. Update `config.py`:

```python
# Change this line:
config = AZURE_CONFIG

# Update the connection string:
AZURE_CONFIG = {
    "type": "azure",
    "connection_string": "Endpoint=sb://YOUR-NAMESPACE.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=YOUR-KEY"
}
```

4. Run the same application:

```bash
python main.py
```

## Key Design Principles

1. **Queue-Agnostic Interface**: `QueueConnector` abstract class defines the contract
2. **No Direct Dependencies**: Application code (`main.py`) never imports queue-specific libraries
3. **Factory Pattern**: `get_queue_connector()` returns the appropriate implementation
4. **Configuration-Driven**: Switch queues by changing config, not code
5. **Modular Structure**: Each connector in its own folder for easy maintenance

## Adding New Queue Connectors

To add a new queue system (e.g., RabbitMQ, AWS SQS, GCP Pub/Sub):

### Step 1: Create Connector Folder

```bash
mkdir queue_connector/rabbitmq
```

### Step 2: Create `__init__.py`

```python
# queue_connector/rabbitmq/__init__.py
from .connector import RabbitMQConnector

__all__ = ['RabbitMQConnector']
```

### Step 3: Implement Connector

```python
# queue_connector/rabbitmq/connector.py
from typing import Callable, Dict, Any, Optional
from ..base import QueueConnector

class RabbitMQConnector(QueueConnector):
    def __init__(self, host: str = "localhost", port: int = 5672):
        # Initialize RabbitMQ connection
        pass
    
    def publish(self, channel: str, message: Dict[str, Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        # Implement publish logic
        pass
    
    def subscribe(self, channel: str, handler: Callable[[Dict[str, Any]], None], stop_event=None) -> None:
        # Implement subscribe logic
        pass
    
    def close(self) -> None:
        # Cleanup connections
        pass
```

### Step 4: Update Factory

```python
# queue_connector/factory.py
from .rabbitmq import RabbitMQConnector

def get_queue_connector(config: Dict[str, Any]) -> QueueConnector:
    queue_type = config.get("type")
    
    if queue_type == "kafka":
        # ... existing code
    elif queue_type == "azure":
        # ... existing code
    elif queue_type == "rabbitmq":
        host = config.get("host", "localhost")
        port = config.get("port", 5672)
        return RabbitMQConnector(host=host, port=port)
    else:
        raise ValueError(f"Unsupported queue type: {queue_type}")
```

### Step 5: Add Configuration

```python
# config.py
RABBITMQ_CONFIG = {
    "type": "rabbitmq",
    "host": "localhost",
    "port": 5672
}
```

### Step 6: Update Requirements

```txt
# requirements.txt
pika==1.3.2  # For RabbitMQ
```

That's it! The same application code will now work with RabbitMQ.

## Configuration Examples

### Kafka
```python
config = {
    "type": "kafka",
    "bootstrap_servers": "localhost:9092"
}
```

### Azure Service Bus
```python
config = {
    "type": "azure",
    "connection_string": "Endpoint=sb://...",
    "queue_name": "test_event"
}
```

### RabbitMQ
```python
config = {
    "type": "rabbitmq",
    "host": "localhost",
    "port": 5672,
    "username": "guest",
    "password": "guest"
}
```

### Future: AWS SQS
```python
config = {
    "type": "aws_sqs",
    "region": "us-east-1",
    "queue_url": "https://sqs.us-east-1.amazonaws.com/..."
}
```

### Future: GCP Pub/Sub
```python
config = {
    "type": "gcp_pubsub",
    "project_id": "my-project",
    "credentials_path": "/path/to/credentials.json"
}
```

## Demonstration

The same application code:

```python
queue = get_queue_connector(config)
queue.publish("test_event", {"id": "1", "message": "hello world"})
queue.subscribe("test_event", message_handler)
```

Works with ANY queue system by just changing the config!

## Cleanup

Stop Kafka:
```bash
docker-compose down
```

## Next Steps (Future Phases)

- [ ] Add RabbitMQ connector
- [ ] Add AWS SQS/SNS connector
- [ ] Add GCP Pub/Sub connector
- [ ] Add retry logic with exponential backoff
- [ ] Add authentication handling
- [ ] Add message batching
- [ ] Add dead letter queue support
- [ ] Add monitoring and metrics
- [ ] Add circuit breaker pattern
- [ ] Add message schema validation

## License

MIT
