# OpenShift Production Deployment

This guide covers deploying the Kafka consumer auto-scaling solution to OpenShift/Kubernetes using KEDA for production-grade auto-scaling.

## Prerequisites

- OpenShift cluster (4.12+) or Kubernetes (1.24+)
- `oc` CLI or `kubectl` installed and configured
- Cluster admin access (for operator installation)
- Container registry access (Quay.io, Docker Hub, or private registry)

## Architecture Overview

```
┌─────────────────────────────────────────────────────┐
│                   OpenShift Cluster                  │
│                                                       │
│  ┌────────────┐    ┌─────────────┐                  │
│  │  Strimzi   │───▶│    Kafka    │                  │
│  │  Operator  │    │   Cluster   │                  │
│  └────────────┘    └─────────────┘                  │
│                           │                          │
│                           ▼                          │
│  ┌────────────┐    ┌─────────────┐                  │
│  │    KEDA    │───▶│  Consumer   │                  │
│  │  Operator  │    │    Pods     │ (Auto-scaling)   │
│  └────────────┘    └─────────────┘                  │
│                           │                          │
│                           ▼                          │
│                    ┌─────────────┐                  │
│                    │ Prometheus  │                  │
│                    │  Metrics    │                  │
│                    └─────────────┘                  │
└─────────────────────────────────────────────────────┘
```

## Installation Steps

### Step 1: Create Project

```bash
# Login to OpenShift
oc login <your-cluster-url>

# Create project/namespace
oc new-project kafka-autoscale

# Verify
oc project kafka-autoscale
```

### Step 2: Install Strimzi Kafka Operator

```bash
# Subscribe to Strimzi operator
cat <<EOF | oc apply -f -
apiVersion: operators.coreos.com/v1alpha1
kind: Subscription
metadata:
  name: strimzi-kafka-operator
  namespace: kafka-autoscale
spec:
  channel: stable
  name: strimzi-kafka-operator
  source: community-operators
  sourceNamespace: openshift-marketplace
EOF

# Wait for operator to be ready
oc wait --for=condition=Ready pod \
  -l name=strimzi-cluster-operator \
  -n kafka-autoscale \
  --timeout=300s
```

### Step 3: Install KEDA Operator

```bash
# Subscribe to KEDA operator
cat <<EOF | oc apply -f -
apiVersion: operators.coreos.com/v1alpha1
kind: Subscription
metadata:
  name: keda
  namespace: openshift-operators
spec:
  channel: stable
  name: keda
  source: community-operators
  sourceNamespace: openshift-marketplace
EOF

# Verify KEDA is running
oc get pods -n openshift-operators | grep keda
```

### Step 4: Deploy Kafka Cluster

```bash
# Apply Kafka cluster configuration
oc apply -f openshift/kafka-cluster.yaml

# Wait for Kafka cluster to be ready (this takes 5-10 minutes)
oc wait kafka/kafka-cluster --for=condition=Ready --timeout=600s -n kafka-autoscale

# Verify Kafka pods
oc get pods -l strimzi.io/cluster=kafka-cluster
```

Expected output:
```
NAME                         READY   STATUS    RESTARTS   AGE
kafka-cluster-kafka-0        1/1     Running   0          5m
kafka-cluster-kafka-1        1/1     Running   0          5m
kafka-cluster-kafka-2        1/1     Running   0          5m
kafka-cluster-zookeeper-0    1/1     Running   0          6m
kafka-cluster-zookeeper-1    1/1     Running   0          6m
kafka-cluster-zookeeper-2    1/1     Running   0          6m
```

### Step 5: Build and Push Consumer Image

```bash
# Build consumer image
docker build -f Dockerfile.consumer -t quay.io/<your-org>/kafka-consumer:latest .

# Login to registry
docker login quay.io

# Push image
docker push quay.io/<your-org>/kafka-consumer:latest

# Or use OpenShift BuildConfig
oc new-build --name kafka-consumer \
  --binary \
  --strategy docker \
  --to kafka-consumer:latest

oc start-build kafka-consumer --from-dir=. --follow
```

### Step 6: Deploy Consumer Application

```bash
# Update image in deployment
sed -i 's|quay.io/vishalsde2020/kafka-consumer:latest|quay.io/<your-org>/kafka-consumer:latest|g' \
  openshift/consumer-deployment.yaml

# Deploy consumer
oc apply -f openshift/consumer-deployment.yaml

# Verify deployment
oc get deployment kafka-consumer
oc get pods -l app=kafka-consumer
```

### Step 7: Deploy KEDA ScaledObject

```bash
# Apply KEDA auto-scaler configuration
oc apply -f openshift/keda-scaledobject.yaml

# Verify ScaledObject
oc get scaledobject
oc describe scaledobject kafka-consumer-scaler

# Check HPA created by KEDA
oc get hpa
```

### Step 8: Deploy Producer (Load Generator)

```bash
# Build and deploy producer
docker build -f Dockerfile.producer -t quay.io/<your-org>/kafka-producer:latest .
docker push quay.io/<your-org>/kafka-producer:latest

# Create producer deployment
cat <<EOF | oc apply -f -
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-producer
  namespace: kafka-autoscale
spec:
  replicas: 1
  selector:
    matchLabels:
      app: kafka-producer
  template:
    metadata:
      labels:
        app: kafka-producer
    spec:
      containers:
      - name: producer
        image: quay.io/<your-org>/kafka-producer:latest
        env:
        - name: KAFKA_BOOTSTRAP_SERVERS
          value: "kafka-cluster-kafka-bootstrap:9092"
        - name: KAFKA_TOPIC
          value: "test-topic"
        - name: MESSAGES_PER_SECOND
          value: "100"
        command: ["python", "producer/producer.py", "--rate", "100"]
EOF
```

## Testing Auto-Scaling

### Test 1: Generate Load and Watch Scaling

```bash
# Terminal 1: Watch pods
watch oc get pods -l app=kafka-consumer

# Terminal 2: Monitor KEDA scaler
watch "oc get scaledobject kafka-consumer-scaler && oc get hpa"

# Terminal 3: Generate high load
oc exec -it deployment/kafka-producer -- \
  python producer/producer.py --rate 5000 --duration 300
```

**Expected Behavior:**
1. Consumer lag increases
2. KEDA detects lag > 1000 per consumer
3. HPA scales up consumer pods
4. New pods start and join consumer group
5. Lag decreases as processing capacity increases

### Test 2: Scale Down After Load

```bash
# Stop producer
oc scale deployment/kafka-producer --replicas=0

# Watch auto-scale down (takes ~5 minutes due to stabilization window)
watch oc get pods -l app=kafka-consumer
```

### Test 3: Verify Metrics

```bash
# Port-forward to consumer metrics
oc port-forward svc/kafka-consumer 8000:8000

# In another terminal, check metrics
curl http://localhost:8000/metrics | grep kafka
```

## Monitoring Setup

### Deploy Prometheus ServiceMonitor

```bash
cat <<EOF | oc apply -f -
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: kafka-consumer-monitor
  namespace: kafka-autoscale
  labels:
    app: kafka-consumer
spec:
  selector:
    matchLabels:
      app: kafka-consumer
  endpoints:
  - port: metrics
    interval: 30s
    path: /metrics
EOF
```

### Access Grafana Dashboard

```bash
# Get Grafana route (if using OpenShift monitoring)
oc get route grafana -n openshift-monitoring

# Or deploy custom Grafana
oc apply -f openshift/monitoring.yaml
```

## Configuration Tuning

### Adjust KEDA Scaling Parameters

```yaml
# Edit ScaledObject
oc edit scaledobject kafka-consumer-scaler

# Key parameters:
spec:
  minReplicaCount: 1      # Minimum pods
  maxReplicaCount: 20     # Maximum pods
  pollingInterval: 30     # Check interval (seconds)
  cooldownPeriod: 60      # Scale-down delay (seconds)
  triggers:
  - type: kafka
    metadata:
      lagThreshold: "1000" # Messages per consumer
```

### Adjust Consumer Resources

```bash
# Edit deployment
oc edit deployment kafka-consumer

# Adjust resources:
resources:
  requests:
    memory: "512Mi"  # Increase for high throughput
    cpu: "200m"
  limits:
    memory: "1Gi"
    cpu: "1000m"
```

### Configure Kafka Topic Partitions

```bash
# Increase partitions for better parallelism
oc exec -it kafka-cluster-kafka-0 -- bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --alter \
  --topic test-topic \
  --partitions 12
```

## Production Best Practices

### 1. Resource Limits

- Set appropriate CPU/Memory limits
- Use resource quotas for the namespace
- Monitor resource usage patterns

### 2. High Availability

- Run Kafka with 3+ brokers
- Use replication factor of 3
- Deploy consumers across availability zones

### 3. Security

```bash
# Enable TLS for Kafka
# Update kafka-cluster.yaml:
listeners:
  - name: tls
    port: 9093
    type: internal
    tls: true
    authentication:
      type: scram-sha-512

# Create Kafka user with SCRAM
oc apply -f - <<EOF
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaUser
metadata:
  name: consumer-user
  namespace: kafka-autoscale
  labels:
    strimzi.io/cluster: kafka-cluster
spec:
  authentication:
    type: scram-sha-512
  authorization:
    type: simple
    acls:
    - resource:
        type: topic
        name: test-topic
      operations:
        - Read
        - Describe
    - resource:
        type: group
        name: consumer-group
      operations:
        - Read
EOF
```

### 4. Monitoring Alerts

```yaml
# Create PrometheusRule for alerts
apiVersion: monitoring.coreos.com/v1
kind: PrometheusRule
metadata:
  name: kafka-consumer-alerts
  namespace: kafka-autoscale
spec:
  groups:
  - name: kafka-consumer
    interval: 30s
    rules:
    - alert: HighConsumerLag
      expr: kafka_consumer_lag > 5000
      for: 5m
      labels:
        severity: warning
      annotations:
        summary: "High consumer lag detected"
    - alert: ConsumerGroupDown
      expr: kafka_consumer_active == 0
      for: 2m
      labels:
        severity: critical
      annotations:
        summary: "No active consumers in group"
```

## Troubleshooting

### KEDA Not Scaling

```bash
# Check KEDA operator logs
oc logs -n openshift-operators deployment/keda-operator

# Check ScaledObject status
oc describe scaledobject kafka-consumer-scaler

# Verify HPA
oc get hpa -o yaml
```

### Kafka Connection Issues

```bash
# Test connectivity from consumer pod
oc exec -it deployment/kafka-consumer -- \
  python -c "from kafka import KafkaConsumer; print(KafkaConsumer(bootstrap_servers='kafka-cluster-kafka-bootstrap:9092'))"

# Check Kafka service
oc get svc kafka-cluster-kafka-bootstrap
```

### Consumer Pods Not Starting

```bash
# Check pod events
oc describe pod <pod-name>

# Check logs
oc logs <pod-name>

# Verify image pull
oc get events | grep -i pull
```

## Cleanup

```bash
# Delete KEDA ScaledObject
oc delete scaledobject kafka-consumer-scaler

# Delete consumer deployment
oc delete deployment kafka-consumer

# Delete Kafka cluster
oc delete kafka kafka-cluster

# Delete operators (if needed)
oc delete subscription strimzi-kafka-operator -n kafka-autoscale
oc delete subscription keda -n openshift-operators

# Delete project
oc delete project kafka-autoscale
```

## Next Steps

- Configure persistent storage for Kafka
- Set up disaster recovery
- Implement message schema registry
- Add application-level monitoring
- Create CI/CD pipeline for deployments

## Support

- Strimzi Documentation: https://strimzi.io/docs/
- KEDA Documentation: https://keda.sh/docs/
- OpenShift Documentation: https://docs.openshift.com/
