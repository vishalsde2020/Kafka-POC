# Kafka Consumer Auto-Scaling POC

This project demonstrates Kafka consumer auto-scaling in two environments:
1. **Local Development** - Using Docker Compose with Python-based auto-scaler
2. **OpenShift/Kubernetes** - Using KEDA (Kubernetes Event Driven Autoscaling)

## Architecture

```
┌─────────────┐      ┌─────────────┐      ┌──────────────────┐
│   Producer  │─────▶│    Kafka    │◀─────│ Consumer Group   │
│  (Load Gen) │      │   Cluster   │      │ (Auto-Scaling)   │
└─────────────┘      └─────────────┘      └──────────────────┘
                            │
                            ▼
                     ┌─────────────┐
                     │  Monitoring │
                     │ (Prometheus)│
                     └─────────────┘
```

## Features

- ✅ **Kafka Lag-based Scaling** - Scale consumers based on consumer group lag
- ✅ **Local Development** - Full stack with Docker Compose
- ✅ **Production Ready** - OpenShift/K8s deployment with KEDA
- ✅ **Metrics & Monitoring** - Prometheus metrics export
- ✅ **Configurable** - Environment-based configuration
- ✅ **Health Checks** - Liveness and readiness probes

## Quick Start

### Local Development (Laptop)

```bash
# Start the entire stack
docker-compose up -d

# Watch auto-scaling in action
docker-compose logs -f autoscaler

# Generate load to trigger scaling
docker-compose exec producer python producer.py --rate 1000

# Monitor consumer lag
docker-compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group consumer-group \
  --describe
```

### OpenShift Deployment

```bash
# Login to OpenShift
oc login <your-cluster>

# Create project
oc new-project kafka-autoscale

# Deploy Kafka operator
oc apply -f openshift/kafka-operator.yaml

# Deploy application
oc apply -f openshift/

# Watch pods auto-scale
watch oc get pods
```

## Project Structure

```
.
├── README.md
├── docker-compose.yml           # Local development stack
├── requirements.txt             # Python dependencies
├── consumer/
│   ├── consumer.py             # Kafka consumer application
│   ├── config.py               # Configuration management
│   └── metrics.py              # Prometheus metrics
├── producer/
│   └── producer.py             # Load generator
├── autoscaler/
│   └── autoscaler.py           # Local auto-scaling logic
├── openshift/
│   ├── kafka-cluster.yaml      # Kafka cluster config
│   ├── consumer-deployment.yaml # Consumer deployment
│   ├── keda-scaledobject.yaml  # KEDA auto-scaler
│   └── monitoring.yaml         # Prometheus ServiceMonitor
├── docs/
│   ├── LOCAL_SETUP.md          # Local development guide
│   ├── OPENSHIFT_SETUP.md      # OpenShift deployment guide
│   └── ARCHITECTURE.md         # Detailed architecture
└── scripts/
    ├── build-image.sh          # Build container image
    └── test-scaling.sh         # Test auto-scaling
```

## Scaling Mechanisms

### Local (Docker Compose)
- **Autoscaler Service** monitors Kafka consumer lag every 30 seconds
- Scales consumer containers up/down based on lag threshold
- Uses Docker API to manage consumer replicas

### OpenShift (Production)
- **KEDA ScaledObject** monitors Kafka consumer lag via Kafka metrics
- HorizontalPodAutoscaler (HPA) scales consumer pods
- Scales based on: `lagThreshold`, `consumerGroup`, `topic`

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker addresses | `localhost:9092` |
| `KAFKA_TOPIC` | Topic to consume | `test-topic` |
| `KAFKA_GROUP_ID` | Consumer group ID | `consumer-group` |
| `MIN_REPLICAS` | Minimum consumers | `1` |
| `MAX_REPLICAS` | Maximum consumers | `10` |
| `LAG_THRESHOLD` | Messages per consumer before scaling | `1000` |
| `SCALE_UP_THRESHOLD` | Avg lag to scale up | `1000` |
| `SCALE_DOWN_THRESHOLD` | Avg lag to scale down | `100` |

## Monitoring

- **Consumer Lag**: Primary scaling metric
- **Processing Rate**: Messages processed per second
- **Error Rate**: Failed message processing
- **Active Consumers**: Current replica count

Access metrics:
```bash
# Local
curl http://localhost:8000/metrics

# OpenShift
oc port-forward svc/consumer-metrics 8000:8000
curl http://localhost:8000/metrics
```

## Testing Auto-Scaling

```bash
# Generate high load (should scale up)
./scripts/test-scaling.sh --mode spike --rate 5000

# Generate sustained load (should maintain scale)
./scripts/test-scaling.sh --mode sustained --rate 2000

# Stop load (should scale down)
./scripts/test-scaling.sh --mode stop
```

## Troubleshooting

### Local Issues

**Consumers not scaling:**
```bash
# Check autoscaler logs
docker-compose logs autoscaler

# Check consumer lag
docker-compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --group consumer-group --describe
```

**Kafka connection issues:**
```bash
# Verify Kafka is running
docker-compose ps kafka

# Check Kafka logs
docker-compose logs kafka
```

### OpenShift Issues

**KEDA not scaling:**
```bash
# Check KEDA operator logs
oc logs -n keda deployment/keda-operator

# Check ScaledObject status
oc get scaledobject consumer-scaler -o yaml

# Verify HPA is created
oc get hpa
```

**Pods not starting:**
```bash
# Check pod events
oc describe pod <pod-name>

# Check application logs
oc logs <pod-name>
```

## Performance Tuning

### Consumer Performance
- Adjust `max.poll.records` for batch size
- Tune `fetch.min.bytes` and `fetch.max.wait.ms`
- Configure `session.timeout.ms` for faster rebalancing

### Scaling Performance
- Lower `LAG_THRESHOLD` for more aggressive scaling
- Adjust KEDA `pollingInterval` (default: 30s)
- Configure `cooldownPeriod` to prevent thrashing

## Contributing

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## License

MIT License - see LICENSE file for details

## Resources

- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [KEDA Documentation](https://keda.sh/docs/)
- [OpenShift Documentation](https://docs.openshift.com/)
- [Prometheus Metrics](https://prometheus.io/docs/)

## Support

For issues and questions:
- GitHub Issues: [Create an issue](https://github.com/vishalsde2020/Kafka-POC/issues)
- Documentation: See `docs/` folder
