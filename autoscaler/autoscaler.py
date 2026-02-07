#!/usr/bin/env python3
"""
Kafka Consumer Auto-Scaler for Docker Compose
Monitors consumer lag and scales Docker containers dynamically.
"""
import os
import sys
import time
import logging
import signal
from typing import Dict, List
from dataclasses import dataclass

import docker
from kafka.admin import KafkaAdminClient
from kafka.structs import TopicPartition

logging.basicConfig(
    level=os.getenv('LOG_LEVEL', 'INFO'),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class ScalingConfig:
    """Auto-scaling configuration."""
    bootstrap_servers: str
    group_id: str
    topic: str
    min_replicas: int
    max_replicas: int
    scale_up_threshold: int
    scale_down_threshold: int
    check_interval: int
    cooldown_period: int = 60  # Seconds between scaling actions


class ConsumerLagMonitor:
    """Monitor Kafka consumer lag."""
    
    def __init__(self, config: ScalingConfig):
        self.config = config
        self.admin_client = None
        self._connect()
    
    def _connect(self):
        """Connect to Kafka."""
        try:
            self.admin_client = KafkaAdminClient(
                bootstrap_servers=self.config.bootstrap_servers.split(','),
                client_id='autoscaler'
            )
            logger.info(f"Connected to Kafka: {self.config.bootstrap_servers}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            raise
    
    def get_consumer_lag(self) -> Dict[int, int]:
        """
        Get consumer lag for each partition.
        
        Returns:
            Dict mapping partition -> lag
        """
        try:
            from kafka import KafkaConsumer
            
            # Create temporary consumer to get offsets
            consumer = KafkaConsumer(
                bootstrap_servers=self.config.bootstrap_servers.split(','),
                group_id=self.config.group_id,
                enable_auto_commit=False
            )
            
            # Get all partitions for topic
            partitions = consumer.partitions_for_topic(self.config.topic)
            if not partitions:
                logger.warning(f"No partitions found for topic {self.config.topic}")
                consumer.close()
                return {}
            
            # Get lag for each partition
            lag_by_partition = {}
            
            for partition_id in partitions:
                tp = TopicPartition(self.config.topic, partition_id)
                
                # Get committed offset (where consumer is)
                committed = consumer.committed(tp)
                if committed is None:
                    committed = 0
                
                # Get end offset (latest message)
                consumer.assign([tp])
                consumer.seek_to_end(tp)
                end_offset = consumer.position(tp)
                
                # Calculate lag
                lag = end_offset - committed
                lag_by_partition[partition_id] = lag
            
            consumer.close()
            return lag_by_partition
            
        except Exception as e:
            logger.error(f"Error getting consumer lag: {e}", exc_info=True)
            return {}
    
    def get_total_lag(self) -> int:
        """Get total lag across all partitions."""
        lag_by_partition = self.get_consumer_lag()
        total_lag = sum(lag_by_partition.values())
        
        if lag_by_partition:
            logger.info(f"Partition lag: {lag_by_partition}")
            logger.info(f"Total lag: {total_lag}")
        
        return total_lag


class DockerScaler:
    """Scale consumer containers using Docker API."""
    
    def __init__(self, config: ScalingConfig):
        self.config = config
        self.docker_client = docker.from_env()
        self.service_name = 'consumer'
        self.project_name = 'kafka-autoscale'
        
    def get_current_replicas(self) -> int:
        """Get current number of consumer containers."""
        try:
            containers = self.docker_client.containers.list(
                filters={
                    'label': [
                        f'com.docker.compose.service={self.service_name}',
                        f'com.docker.compose.project={self.project_name}'
                    ]
                }
            )
            return len(containers)
        except Exception as e:
            logger.error(f"Error getting replica count: {e}")
            return 0
    
    def scale_to(self, desired_replicas: int) -> bool:
        """
        Scale consumer service to desired replicas.
        
        Args:
            desired_replicas: Target number of replicas
            
        Returns:
            bool: True if scaling was successful
        """
        current = self.get_current_replicas()
        
        if desired_replicas == current:
            logger.debug(f"Already at desired replica count: {current}")
            return True
        
        logger.info(f"Scaling from {current} to {desired_replicas} replicas")
        
        try:
            if desired_replicas > current:
                # Scale up - start new containers
                return self._scale_up(current, desired_replicas)
            else:
                # Scale down - stop containers
                return self._scale_down(current, desired_replicas)
                
        except Exception as e:
            logger.error(f"Error during scaling: {e}", exc_info=True)
            return False
    
    def _scale_up(self, current: int, target: int) -> bool:
        """Scale up by starting new containers."""
        containers_to_start = target - current
        
        # Get existing consumer container config
        existing = self.docker_client.containers.list(
            filters={
                'label': f'com.docker.compose.service={self.service_name}'
            },
            limit=1
        )
        
        if not existing:
            logger.error("No existing consumer container found to replicate")
            return False
        
        template = existing[0]
        
        # Start new containers
        for i in range(containers_to_start):
            try:
                container = self.docker_client.containers.run(
                    template.image.tags[0],
                    detach=True,
                    network=f'{self.project_name}_kafka-net',
                    environment=template.attrs['Config']['Env'],
                    labels={
                        'com.docker.compose.service': self.service_name,
                        'com.docker.compose.project': self.project_name,
                        'autoscaled': 'true'
                    }
                )
                logger.info(f"Started new consumer container: {container.short_id}")
            except Exception as e:
                logger.error(f"Failed to start container: {e}")
                return False
        
        return True
    
    def _scale_down(self, current: int, target: int) -> bool:
        """Scale down by stopping containers."""
        containers_to_stop = current - target
        
        # Get autoscaled containers (don't touch the original)
        containers = self.docker_client.containers.list(
            filters={
                'label': [
                    f'com.docker.compose.service={self.service_name}',
                    'autoscaled=true'
                ]
            }
        )
        
        # Stop excess containers
        for i, container in enumerate(containers[:containers_to_stop]):
            try:
                logger.info(f"Stopping consumer container: {container.short_id}")
                container.stop(timeout=30)
                container.remove()
            except Exception as e:
                logger.error(f"Failed to stop container: {e}")
        
        return True


class AutoScaler:
    """Main auto-scaler orchestrator."""
    
    def __init__(self, config: ScalingConfig):
        self.config = config
        self.lag_monitor = ConsumerLagMonitor(config)
        self.scaler = DockerScaler(config)
        self.running = False
        self.last_scale_time = 0
        
        # Setup signal handlers
        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        logger.info(f"Received signal {signum}, shutting down...")
        self.running = False
    
    def calculate_desired_replicas(self, total_lag: int, current_replicas: int) -> int:
        """
        Calculate desired number of replicas based on lag.
        
        Args:
            total_lag: Total consumer lag
            current_replicas: Current number of replicas
            
        Returns:
            Desired number of replicas
        """
        if total_lag == 0:
            return max(self.config.min_replicas, 1)
        
        # Calculate average lag per consumer
        avg_lag_per_consumer = total_lag / current_replicas if current_replicas > 0 else total_lag
        
        # Scale up if average lag exceeds threshold
        if avg_lag_per_consumer > self.config.scale_up_threshold:
            # Calculate how many consumers we need
            desired = int(total_lag / self.config.scale_up_threshold) + 1
            desired = min(desired, self.config.max_replicas)
            logger.info(
                f"Scale up triggered - Avg lag: {avg_lag_per_consumer:.0f}, "
                f"Threshold: {self.config.scale_up_threshold}"
            )
            return desired
        
        # Scale down if average lag is well below threshold
        elif avg_lag_per_consumer < self.config.scale_down_threshold:
            desired = max(int(total_lag / self.config.scale_up_threshold) + 1, self.config.min_replicas)
            if desired < current_replicas:
                logger.info(
                    f"Scale down triggered - Avg lag: {avg_lag_per_consumer:.0f}, "
                    f"Threshold: {self.config.scale_down_threshold}"
                )
                return desired
        
        # No scaling needed
        return current_replicas
    
    def check_and_scale(self):
        """Check lag and scale if necessary."""
        # Get current state
        total_lag = self.lag_monitor.get_total_lag()
        current_replicas = self.scaler.get_current_replicas()
        
        logger.info(f"Current state - Replicas: {current_replicas}, Total lag: {total_lag}")
        
        # Calculate desired replicas
        desired_replicas = self.calculate_desired_replicas(total_lag, current_replicas)
        
        # Check cooldown period
        time_since_last_scale = time.time() - self.last_scale_time
        if time_since_last_scale < self.config.cooldown_period and desired_replicas != current_replicas:
            logger.info(
                f"In cooldown period ({time_since_last_scale:.0f}s / {self.config.cooldown_period}s)"
            )
            return
        
        # Scale if needed
        if desired_replicas != current_replicas:
            logger.info(f"Scaling: {current_replicas} -> {desired_replicas} replicas")
            if self.scaler.scale_to(desired_replicas):
                self.last_scale_time = time.time()
                logger.info("Scaling completed successfully")
            else:
                logger.error("Scaling failed")
    
    def run(self):
        """Main auto-scaler loop."""
        logger.info("=" * 60)
        logger.info("Kafka Consumer Auto-Scaler")
        logger.info("=" * 60)
        logger.info(f"Configuration:")
        logger.info(f"  Topic: {self.config.topic}")
        logger.info(f"  Consumer Group: {self.config.group_id}")
        logger.info(f"  Min Replicas: {self.config.min_replicas}")
        logger.info(f"  Max Replicas: {self.config.max_replicas}")
        logger.info(f"  Scale Up Threshold: {self.config.scale_up_threshold}")
        logger.info(f"  Scale Down Threshold: {self.config.scale_down_threshold}")
        logger.info(f"  Check Interval: {self.config.check_interval}s")
        logger.info("=" * 60)
        
        self.running = True
        
        while self.running:
            try:
                self.check_and_scale()
                time.sleep(self.config.check_interval)
            except KeyboardInterrupt:
                logger.info("Received interrupt, stopping...")
                break
            except Exception as e:
                logger.error(f"Error in main loop: {e}", exc_info=True)
                time.sleep(self.config.check_interval)
        
        logger.info("Auto-scaler stopped")


def main():
    """Main entry point."""
    config = ScalingConfig(
        bootstrap_servers=os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        group_id=os.getenv('KAFKA_GROUP_ID', 'consumer-group'),
        topic=os.getenv('KAFKA_TOPIC', 'test-topic'),
        min_replicas=int(os.getenv('MIN_REPLICAS', '1')),
        max_replicas=int(os.getenv('MAX_REPLICAS', '10')),
        scale_up_threshold=int(os.getenv('SCALE_UP_THRESHOLD', '1000')),
        scale_down_threshold=int(os.getenv('SCALE_DOWN_THRESHOLD', '100')),
        check_interval=int(os.getenv('CHECK_INTERVAL', '30'))
    )
    
    scaler = AutoScaler(config)
    scaler.run()


if __name__ == '__main__':
    main()
