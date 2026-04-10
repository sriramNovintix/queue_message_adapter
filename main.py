"""
Main application demonstrating queue abstraction

This file does NOT import Kafka or Azure directly.
It only uses the QueueConnector interface.
"""
import time
import threading
from queue_connector import get_queue_connector
from config import config


def message_handler(message):
    """Handler function for received messages"""
    print(f"✓ Application received: {message}")


def main():
    # Get the appropriate connector based on config
    queue = get_queue_connector(config)
    
    print(f"\n{'='*60}")
    print(f"Using Queue Type: {config['type'].upper()}")
    print(f"{'='*60}\n")
    
    # Channel name (maps to Kafka topic or Azure queue)
    channel = "test_event"
    
    # Start subscriber in a separate thread
    stop_event = threading.Event()
    
    def subscribe_thread():
        try:
            queue.subscribe(channel, message_handler, stop_event)
        except KeyboardInterrupt:
            pass
    
    subscriber = threading.Thread(target=subscribe_thread, daemon=True)
    subscriber.start()
    
    # Give subscriber time to connect
    time.sleep(3)
    
    # Publish messages
    print("\n--- Publishing Messages ---\n")
    
    messages = [
        {"id": "1", "message": "hello world"},
        {"id": "2", "message": "testing queue abstraction"},
        {"id": "3", "message": "phase 1 complete"}
    ]
    
    for msg in messages:
        queue.publish(channel, msg)
        time.sleep(1)
    
    # Wait for messages to be processed
    print("\n--- Waiting for messages to be processed ---\n")
    time.sleep(5)
    
    # Signal subscriber to stop
    stop_event.set()
    time.sleep(1)
    
    # Cleanup
    queue.close()
    print("\n✓ Demo complete!")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\nShutting down...")
