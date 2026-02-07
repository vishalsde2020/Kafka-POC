#!/usr/bin/env python3
"""
Kafka Producer / Load Generator
Generates configurable load for testing auto-scaling.
"""
import os
import sys
import json
import time
import logging
import random
import argparse
from typing import Dict, Any
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

logging.basicConfig(
    level=os.getenv('LOG_LEVEL', 'INFO'),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class LoadGenerator:
    """Generate test messages for Kafka with configurable patterns."""
    
    LOAD_PATTERNS = {
        'constant': 'Steady constant rate',
        'spike': 'Sudden spike then return to baseline',
        'wave': 'Sinusoidal wave pattern',
        'ramp': 'Gradual increase over time',
        'burst': 'Random bursts of traffic'
    }
    
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        base_rate: int = 100,
        pattern: str = 'constant'
    ):
        self.topic = topic
        self.base_rate = base_rate
        self.pattern = pattern
        self.messages_sent = 0
        self.start_time = time.time()
        
        logger.info(f"Initializing producer - Bootstrap servers: {bootstrap_servers}")
        logger.info(f"Topic: {topic}, Base rate: {base_rate} msgs/sec, Pattern: {pattern}")
        
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers.split(','),
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3,
            compression_type='gzip'
        )
    
    def generate_message(self, msg_id: int) -> Dict[str, Any]:
        """Generate a test message."""
        return {
            'id': msg_id,
            'timestamp': datetime.now().isoformat(),
            'data': {
                'sensor_id': f"sensor-{random.randint(1, 100)}",
                'temperature': round(random.uniform(15.0, 35.0), 2),
                'humidity': round(random.uniform(30.0, 80.0), 2),
                'pressure': round(random.uniform(980.0, 1020.0), 2)
            },
            'metadata': {
                'source': 'load-generator',
                'version': '1.0'
            }
        }
    
    def calculate_rate(self, elapsed_seconds: float) -> int:
        """Calculate current rate based on pattern."""
        if self.pattern == 'constant':
            return self.base_rate
        
        elif self.pattern == 'spike':
            # Spike at 30 seconds, return to baseline
            if 25 < elapsed_seconds < 35:
                return self.base_rate * 10
            return self.base_rate
        
        elif self.pattern == 'wave':
            # Sinusoidal wave with period of 60 seconds
            import math
            factor = 1 + math.sin(elapsed_seconds * 2 * math.pi / 60)
            return int(self.base_rate * factor)
        
        elif self.pattern == 'ramp':
            # Linear increase over 5 minutes
            factor = 1 + (elapsed_seconds / 300) * 9  # 1x to 10x
            return int(self.base_rate * min(factor, 10))
        
        elif self.pattern == 'burst':
            # Random bursts
            if random.random() < 0.1:  # 10% chance of burst
                return self.base_rate * random.randint(5, 15)
            return self.base_rate
        
        return self.base_rate
    
    def send_message(self, message: Dict[str, Any], key: str = None):
        """Send a message to Kafka."""
        try:
            future = self.producer.send(self.topic, value=message, key=key)
            # Wait for send to complete (with timeout)
            future.get(timeout=10)
            self.messages_sent += 1
            
        except KafkaError as e:
            logger.error(f"Failed to send message: {e}")
    
    def run(self, duration_seconds: int = None):
        """Run the load generator."""
        logger.info(f"Starting load generation - Pattern: {self.pattern}")
        logger.info("Press Ctrl+C to stop")
        
        try:
            iteration = 0
            while True:
                iteration += 1
                elapsed = time.time() - self.start_time
                
                # Check duration limit
                if duration_seconds and elapsed > duration_seconds:
                    logger.info(f"Duration limit reached ({duration_seconds}s)")
                    break
                
                # Calculate current rate
                current_rate = self.calculate_rate(elapsed)
                messages_per_iteration = max(1, current_rate // 10)  # 100ms iterations
                
                # Send messages
                for i in range(messages_per_iteration):
                    msg_id = self.messages_sent + i + 1
                    message = self.generate_message(msg_id)
                    key = f"key-{msg_id % 10}"  # Distribute across partitions
                    self.send_message(message, key)
                
                # Log progress every 10 seconds
                if iteration % 100 == 0:
                    avg_rate = self.messages_sent / elapsed
                    logger.info(
                        f"Sent {self.messages_sent} messages "
                        f"(current rate: {current_rate}/s, avg: {avg_rate:.1f}/s)"
                    )
                
                # Sleep to maintain rate
                time.sleep(0.1)
                
        except KeyboardInterrupt:
            logger.info("Received interrupt, stopping...")
        
        finally:
            self.shutdown()
    
    def shutdown(self):
        """Gracefully shutdown the producer."""
        logger.info("Shutting down producer...")
        elapsed = time.time() - self.start_time
        
        if self.producer:
            self.producer.flush(timeout=10)
            self.producer.close()
        
        logger.info(f"Final stats:")
        logger.info(f"  Total messages sent: {self.messages_sent}")
        logger.info(f"  Duration: {elapsed:.1f}s")
        logger.info(f"  Average rate: {self.messages_sent / elapsed:.1f} msgs/sec")


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description='Kafka Load Generator for Auto-Scaling Testing'
    )
    parser.add_argument(
        '--bootstrap-servers',
        default=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        help='Kafka bootstrap servers'
    )
    parser.add_argument(
        '--topic',
        default=os.getenv('KAFKA_TOPIC', 'test-topic'),
        help='Kafka topic to produce to'
    )
    parser.add_argument(
        '--rate',
        type=int,
        default=int(os.getenv('MESSAGES_PER_SECOND', '100')),
        help='Base message rate (messages per second)'
    )
    parser.add_argument(
        '--pattern',
        choices=LoadGenerator.LOAD_PATTERNS.keys(),
        default='constant',
        help='Load pattern to use'
    )
    parser.add_argument(
        '--duration',
        type=int,
        help='Duration in seconds (default: run forever)'
    )
    parser.add_argument(
        '--list-patterns',
        action='store_true',
        help='List available load patterns'
    )
    
    args = parser.parse_args()
    
    if args.list_patterns:
        print("\nAvailable load patterns:")
        for pattern, description in LoadGenerator.LOAD_PATTERNS.items():
            print(f"  {pattern:12} - {description}")
        sys.exit(0)
    
    logger.info("=" * 60)
    logger.info("Kafka Load Generator")
    logger.info("=" * 60)
    
    generator = LoadGenerator(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        base_rate=args.rate,
        pattern=args.pattern
    )
    
    generator.run(duration_seconds=args.duration)


if __name__ == '__main__':
    main()
