from abc import ABC, abstractmethod
from typing import Callable, Dict, Any, Optional
import threading


class QueueConnector(ABC):
    """Abstract base class for queue connectors"""
    
    @abstractmethod
    def publish(self, channel: str, message: Dict[str, Any], metadata: Optional[Dict[str, Any]] = None) -> None:
        """
        Publish a message to a channel
        
        Args:
            channel: The channel/topic/queue name
            message: The message payload as a dictionary
            metadata: Optional metadata for the message
        """
        pass
    
    @abstractmethod
    def subscribe(self, channel: str, handler: Callable[[Dict[str, Any]], None], stop_event: threading.Event = None) -> None:
        """
        Subscribe to a channel and process messages with the handler
        
        Args:
            channel: The channel/topic/queue name
            handler: Callback function to process received messages
            stop_event: Optional event to signal when to stop consuming
        """
        pass
    
    @abstractmethod
    def close(self) -> None:
        """Close connections and cleanup resources"""
        pass
