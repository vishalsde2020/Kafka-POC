# Local Development Setup

This guide walks you through setting up the Kafka consumer auto-scaling POC on your local machine using Docker Compose.

## Prerequisites

- Docker Desktop or Docker Engine (20.10+)
- Docker Compose (v2.0+)
- At least 8GB RAM available for Docker
- At least 10GB free disk space

## Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/vishalsde2020/Kafka-POC.git
cd Kafka-POC
```

### 2. Start the Stack

```bash
# Start all services
docker-compose up -d

# Verify services are running
docker-compose ps
```

Expected output:
```
NAME                    STATUS          PORTS
zookeeper               running         2181/tcp
kafka                   running         9092/tcp, 9093/tcp
consumer                running         8000/tcp
producer                running         
autoscaler              running         
prometheus              running         9090/tcp
grafana                 running         3000/tcp
```

### 3. Monitor the System

#### Watch Auto-Scaler Logs
```bash
docker-compose logs -f autoscaler
```

#### Check Consumer Lag
```bash
docker-compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group consumer-group \
  --describe
```

#### View Consumer Count
```bash
docker-compose ps consumer
```

### 4. Generate Load

#### Start with Low Load (100 msgs/sec)
```bash
docker-compose exec producer python producer.py --rate 100 --pattern constant
```

#### Generate Spike (triggers scale-up)
```bash
docker-compose exec producer python producer.py --rate 5000 --pattern spike --duration 120
```

#### Generate Wave Pattern
```bash
docker-compose exec producer python producer.py --rate 500 --pattern wave --duration 300
```

### 5. Access Monitoring

#### Prometheus
- URL: http://localhost:9090
- Query examples:
  - `kafka_messages_consumed_total` - Total messages consumed
  - `kafka_consumer_lag` - Consumer lag by partition
  - `kafka_consumer_active` - Active consumers

#### Grafana
- URL: http://localhost:3000
- Default credentials: admin/admin
- Import dashboard from `grafana/dashboards/kafka-consumer.json`

## Testing Auto-Scaling

### Test 1: Scale Up Under Load

```bash
# Terminal 1: Watch logs
docker-compose logs -f autoscaler

# Terminal 2: Generate high load
docker-compose exec producer python producer.py --rate 5000 --duration 300

# Terminal 3: Monitor consumer count
watch docker-compose ps consumer
```

**Expected Behavior:**
- Consumer lag increases
- Auto-scaler detects lag > threshold (1000)
- New consumer containers start
- Lag decreases as consumers process messages
- System stabilizes with multiple consumers

### Test 2: Scale Down When Idle

```bash
# Stop producer
docker-compose stop producer

# Watch auto-scaler
docker-compose logs -f autoscaler
```

**Expected Behavior:**
- Consumer lag decreases to 0
- After cooldown period (60s), auto-scaler scales down
- System returns to minimum replicas (1)

### Test 3: Burst Pattern

```bash
docker-compose exec producer python producer.py --rate 1000 --pattern burst --duration 600
```

**Expected Behavior:**
- Random bursts cause temporary lag spikes
- Auto-scaler responds to sustained lag
- System scales up/down dynamically

## Configuration

### Auto-Scaler Settings

Edit `docker-compose.yml` to adjust auto-scaling behavior:

```yaml
autoscaler:
  environment:
    MIN_REPLICAS: 1           # Minimum consumers (default: 1)
    MAX_REPLICAS: 10          # Maximum consumers (default: 10)
    SCALE_UP_THRESHOLD: 1000  # Lag per consumer to scale up
    SCALE_DOWN_THRESHOLD: 100 # Lag per consumer to scale down
    CHECK_INTERVAL: 30        # How often to check lag (seconds)
```

### Consumer Settings

```yaml
consumer:
  environment:
    KAFKA_MAX_POLL_RECORDS: 500        # Messages per poll
    KAFKA_SESSION_TIMEOUT_MS: 30000    # Session timeout
    KAFKA_HEARTBEAT_INTERVAL_MS: 3000  # Heartbeat interval
```

## Troubleshooting

### Issue: Kafka won't start

**Symptoms:**
- `docker-compose ps` shows kafka as unhealthy
- Consumer can't connect

**Solution:**
```bash
# Check Kafka logs
docker-compose logs kafka

# Restart services
docker-compose restart zookeeper kafka
```

### Issue: Auto-scaler not scaling

**Symptoms:**
- High lag but no new consumers
- Auto-scaler logs show errors

**Solution:**
```bash
# Check auto-scaler logs
docker-compose logs autoscaler

# Verify Docker socket is mounted
docker-compose exec autoscaler ls -la /var/run/docker.sock

# Restart auto-scaler
docker-compose restart autoscaler
```

### Issue: Consumers not processing messages

**Symptoms:**
- Consumers running but lag not decreasing
- No messages being consumed

**Solution:**
```bash
# Check consumer logs
docker-compose logs consumer

# Verify topic exists
docker-compose exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list

# Check consumer group
docker-compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group consumer-group \
  --describe
```

### Issue: Out of memory

**Symptoms:**
- Services crashing
- Docker logs show OOM errors

**Solution:**
```bash
# Increase Docker memory limit (Docker Desktop)
# Settings → Resources → Memory → Increase to 8GB+

# Or reduce replicas
# Edit MAX_REPLICAS in docker-compose.yml
```

## Clean Up

### Stop all services
```bash
docker-compose down
```

### Remove volumes (reset state)
```bash
docker-compose down -v
```

### Remove images
```bash
docker-compose down --rmi all
```

## Advanced Usage

### Custom Producer Rate

```bash
# Start producer with custom rate
docker-compose run --rm producer python producer.py \
  --rate 2000 \
  --pattern ramp \
  --duration 600
```

### Manual Scaling (for testing)

```bash
# Scale to 5 consumers
docker-compose up -d --scale consumer=5

# Scale back to 1
docker-compose up -d --scale consumer=1
```

### Export Metrics

```bash
# Prometheus metrics
curl http://localhost:8000/metrics

# Kafka consumer group metrics
docker-compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group consumer-group \
  --describe \
  > consumer-metrics.txt
```

## Next Steps

Once you're comfortable with local development:
1. Read [OPENSHIFT_SETUP.md](OPENSHIFT_SETUP.md) for production deployment
2. Review [ARCHITECTURE.md](ARCHITECTURE.md) for detailed design
3. Customize the consumer logic in `consumer/consumer.py`

## Support

For issues:
- Check [Troubleshooting](#troubleshooting) section
- Review logs: `docker-compose logs <service>`
- Open GitHub issue: https://github.com/vishalsde2020/Kafka-POC/issues
