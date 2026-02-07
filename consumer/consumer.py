#!/usr/bin/env python3
"""
Kafka Consumer with Prometheus metrics and health checks.
Designed for auto-scaling based on consumer lag.
"""
import os
import sys
import json
import time
import logging
import signal
from typing import Dict, Any
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from prometheus_client import start_http_server, Counter, Gauge, Histogram
import socket

# Configure logging
logging.basicConfig(
    level=os.getenv('LOG_LEVEL', 'INFO'),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Prometheus metrics
MESSAGES_CONSUMED = Counter(
    'kafka_messages_consumed_total',
    'Total number of messages consumed',
    ['topic', 'partition']
)

MESSAGES_FAILED = Counter(
    'kafka_messages_failed_total',
    'Total number of failed message processing',
    ['topic', 'partition', 'error_type']
)

PROCESSING_TIME = Histogram(
    'kafka_message_processing_seconds',
    'Time spent processing messages',
    ['topic']
)

CONSUMER_LAG = Gauge(
    'kafka_consumer_lag',
    'Current consumer lag',
    ['topic', 'partition', 'group']
)

CONSUMER_OFFSET = Gauge(
    'kafka_consumer_offset',
    'Current consumer offset',
    ['topic', 'partition', 'group']
)

CONSUMER_ACTIVE = Gauge(
    'kafka_consumer_active',
    'Consumer is actively processing',
    ['consumer_id', 'group']
)


class ConsumerConfig:
    """Configuration management for Kafka consumer."""
    
    def __init__(self):
        self.bootstrap_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        self.topic = os.getenv('KAFKA_TOPIC', 'test-topic')
        self.group_id = os.getenv('KAFKA_GROUP_ID', 'consumer-group')
        self.auto_offset_reset = os.getenv('KAFKA_AUTO_OFFSET_RESET', 'earliest')
        self.enable_auto_commit = os.getenv('KAFKA_ENABLE_AUTO_COMMIT', 'true').lower() == 'true'
        self.max_poll_records = int(os.getenv('KAFKA_MAX_POLL_RECORDS', '500'))
        self.session_timeout_ms = int(os.getenv('KAFKA_SESSION_TIMEOUT_MS', '30000'))
        self.heartbeat_interval_ms = int(os.getenv('KAFKA_HEARTBEAT_INTERVAL_MS', '3000'))
        self.metrics_port = int(os.getenv('METRICS_PORT', '8000'))
        
        # Consumer identification
        self.consumer_id = f"{socket.gethostname()}-{os.getpid()}"
        
    def to_dict(self) -> Dict[str, Any]:
        """Return configuration as dictionary for KafkaConsumer."""
        return {
            'bootstrap_servers': self.bootstrap_servers.split(','),
            'group_id': self.group_id,
            'auto_offset_reset': self.auto_offset_reset,
            'enable_auto_commit': self.enable_auto_commit,
            'max_poll_records': self.max_poll_records,
            'session_timeout_ms': self.session_timeout_ms,
            'heartbeat_interval_ms': self.heartbeat_interval_ms,
            'value_deserializer': lambda m: json.loads(m.decode('utf-8')),
            'key_deserializer': lambda m: m.decode('utf-8') if m else None,
        }


class MessageProcessor:
    """Process consumed messages with error handling and metrics."""
    
    def __init__(self, config: ConsumerConfig):
        self.config = config
        self.processed_count = 0
        self.failed_count = 0
        
    def process(self, message) -> bool:
        """
        Process a single message.
        
        Args:
            message: Kafka message object
            
        Returns:
            bool: True if processing succeeded, False otherwise
        """
        start_time = time.time()
        
        try:
            # Extract message data
            topic = message.topic
            partition = message.partition
            offset = message.offset
            key = message.key
            value = message.value
            
            logger.debug(
                f"Processing message - Topic: {topic}, Partition: {partition}, "
                f"Offset: {offset}, Key: {key}"
            )
            
            # Simulate processing work
            # In production, this would be your actual business logic
            self._process_business_logic(value)
            
            # Update metrics
            MESSAGES_CONSUMED.labels(topic=topic, partition=partition).inc()
            processing_time = time.time() - start_time
            PROCESSING_TIME.labels(topic=topic).observe(processing_time)
            
            self.processed_count += 1
            
            if self.processed_count % 100 == 0:
                logger.info(
                    f"Processed {self.processed_count} messages "
                    f"(Failed: {self.failed_count})"
                )
            
            return True
            
        except Exception as e:
            logger.error(f"Error processing message: {e}", exc_info=True)
            MESSAGES_FAILED.labels(
                topic=message.topic,
                partition=message.partition,
                error_type=type(e).__name__
            ).inc()
            self.failed_count += 1
            return False
    
    def _process_business_logic(self, value: Dict[str, Any]):
        """
        Implement your business logic here.
        
        Args:
            value: Deserialized message value
        """
        # Example: validate message structure
        if 'timestamp' in value:
            msg_time = datetime.fromisoformat(value['timestamp'])
            processing_delay = (datetime.now() - msg_time).total_seconds()
            logger.debug(f"Message processing delay: {processing_delay:.2f}s")
        
        # Add your business logic here
        # For demo purposes, simulate some processing time
        time.sleep(0.01)  # 10ms processing time


class KafkaConsumerService:
    """Main Kafka consumer service with graceful shutdown."""
    
    def __init__(self):
        self.config = ConsumerConfig()
        self.consumer = None
        self.processor = MessageProcessor(self.config)
        self.running = False
        
        # Setup signal handlers
        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)
        
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        logger.info(f"Received signal {signum}, shutting down gracefully...")
        self.shutdown()
        
    def start(self):
        """Start the consumer service."""
        try:
            logger.info(f"Starting Kafka consumer - ID: {self.config.consumer_id}")
            logger.info(f"Connecting to: {self.config.bootstrap_servers}")
            logger.info(f"Topic: {self.config.topic}, Group: {self.config.group_id}")
            
            # Start Prometheus metrics server
            start_http_server(self.config.metrics_port)
            logger.info(f"Metrics server started on port {self.config.metrics_port}")
            
            # Create consumer
            self.consumer = KafkaConsumer(
                self.config.topic,
                **self.config.to_dict()
            )
            
            # Mark consumer as active
            CONSUMER_ACTIVE.labels(
                consumer_id=self.config.consumer_id,
                group=self.config.group_id
            ).set(1)
            
            self.running = True
            logger.info("Consumer started successfully, waiting for messages...")
            
            # Main consumption loop
            self._consume_loop()
            
        except Exception as e:
            logger.error(f"Failed to start consumer: {e}", exc_info=True)
            sys.exit(1)
    
    def _consume_loop(self):
        """Main message consumption loop."""
        while self.running:
            try:
                # Poll for messages
                messages = self.consumer.poll(timeout_ms=1000, max_records=self.config.max_poll_records)
                
                if not messages:
                    continue
                
                # Process messages
                for topic_partition, records in messages.items():
                    for message in records:
                        if not self.running:
                            break
                        
                        self.processor.process(message)
                        
                        # Update offset metrics
                        CONSUMER_OFFSET.labels(
                            topic=message.topic,
                            partition=message.partition,
                            group=self.config.group_id
                        ).set(message.offset)
                
            except KafkaError as e:
                logger.error(f"Kafka error: {e}", exc_info=True)
                time.sleep(5)  # Back off on errors
                
            except Exception as e:
                logger.error(f"Unexpected error: {e}", exc_info=True)
                time.sleep(5)
    
    def shutdown(self):
        """Gracefully shutdown the consumer."""
        logger.info("Shutting down consumer...")
        self.running = False
        
        if self.consumer:
            try:
                # Mark consumer as inactive
                CONSUMER_ACTIVE.labels(
                    consumer_id=self.config.consumer_id,
                    group=self.config.group_id
                ).set(0)
                
                self.consumer.close()
                logger.info("Consumer closed successfully")
                
            except Exception as e:
                logger.error(f"Error during shutdown: {e}")
        
        logger.info(
            f"Final stats - Processed: {self.processor.processed_count}, "
            f"Failed: {self.processor.failed_count}"
        )


def main():
    """Main entry point."""
    logger.info("=" * 60)
    logger.info("Kafka Consumer Auto-Scaling POC")
    logger.info("=" * 60)
    
    service = KafkaConsumerService()
    service.start()


if __name__ == '__main__':
    main()
