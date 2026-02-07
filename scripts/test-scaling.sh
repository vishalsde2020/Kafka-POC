#!/bin/bash
#
# Test script for Kafka consumer auto-scaling
#

set -e

# Configuration
MODE="${1:-spike}"
RATE="${2:-5000}"
DURATION="${3:-300}"

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

function log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

function log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

function log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

function show_usage() {
    cat << EOF
Kafka Auto-Scaling Test Script

Usage: $0 [MODE] [RATE] [DURATION]

Modes:
  spike       - Generate sudden spike in load (default)
  sustained   - Generate sustained high load
  wave        - Generate wave pattern load
  burst       - Generate random bursts
  ramp        - Gradually increase load
  stop        - Stop load generation

Parameters:
  RATE        - Messages per second (default: 5000)
  DURATION    - Test duration in seconds (default: 300)

Examples:
  $0 spike 5000 300       # Spike test
  $0 sustained 2000 600   # Sustained load
  $0 stop                 # Stop producer

EOF
}

function check_environment() {
    log_info "Checking environment..."
    
    # Check if using Docker Compose or Kubernetes
    if command -v docker-compose &> /dev/null && docker-compose ps &> /dev/null 2>&1; then
        ENV="docker-compose"
        log_info "Detected Docker Compose environment"
    elif command -v oc &> /dev/null && oc status &> /dev/null 2>&1; then
        ENV="openshift"
        log_info "Detected OpenShift environment"
    elif command -v kubectl &> /dev/null && kubectl cluster-info &> /dev/null 2>&1; then
        ENV="kubernetes"
        log_info "Detected Kubernetes environment"
    else
        log_error "No supported environment detected"
        log_error "Please ensure Docker Compose, OpenShift, or Kubernetes is available"
        exit 1
    fi
}

function get_consumer_count() {
    case $ENV in
        docker-compose)
            docker-compose ps consumer | grep -c "Up" || echo "0"
            ;;
        openshift|kubernetes)
            ${ENV/openshift/oc} ${ENV/kubernetes/kubectl} get pods -l app=kafka-consumer --field-selector=status.phase=Running -o name | wc -l
            ;;
    esac
}

function get_consumer_lag() {
    case $ENV in
        docker-compose)
            docker-compose exec -T kafka kafka-consumer-groups.sh \
                --bootstrap-server localhost:9092 \
                --group consumer-group \
                --describe 2>/dev/null | \
                awk 'NR>1 {sum+=$5} END {print sum}'
            ;;
        openshift|kubernetes)
            # Port-forward to Kafka and check lag
            log_warn "Consumer lag check not implemented for K8s/OpenShift in this script"
            echo "N/A"
            ;;
    esac
}

function start_load_generation() {
    local mode=$1
    local rate=$2
    local duration=$3
    
    log_info "Starting load generation..."
    log_info "  Mode: $mode"
    log_info "  Rate: $rate msgs/sec"
    log_info "  Duration: ${duration}s"
    
    case $ENV in
        docker-compose)
            docker-compose exec -d producer python producer.py \
                --rate "$rate" \
                --pattern "$mode" \
                --duration "$duration"
            ;;
        openshift|kubernetes)
            ${ENV/openshift/oc} ${ENV/kubernetes/kubectl} exec -it deployment/kafka-producer -- \
                python producer/producer.py \
                --rate "$rate" \
                --pattern "$mode" \
                --duration "$duration" &
            ;;
    esac
    
    log_info "Load generation started (PID: $!)"
}

function stop_load_generation() {
    log_info "Stopping load generation..."
    
    case $ENV in
        docker-compose)
            docker-compose stop producer
            docker-compose start producer
            ;;
        openshift|kubernetes)
            ${ENV/openshift/oc} ${ENV/kubernetes/kubectl} scale deployment/kafka-producer --replicas=0
            sleep 2
            ${ENV/openshift/oc} ${ENV/kubernetes/kubectl} scale deployment/kafka-producer --replicas=1
            ;;
    esac
    
    log_info "Load generation stopped"
}

function monitor_scaling() {
    local duration=$1
    local start_time=$(date +%s)
    local end_time=$((start_time + duration))
    
    log_info "Monitoring auto-scaling for ${duration}s..."
    echo ""
    printf "%-10s %-15s %-15s\n" "Time" "Consumers" "Lag"
    printf "%-10s %-15s %-15s\n" "----" "---------" "---"
    
    while [ $(date +%s) -lt $end_time ]; do
        local elapsed=$(($(date +%s) - start_time))
        local consumers=$(get_consumer_count)
        local lag=$(get_consumer_lag)
        
        printf "%-10s %-15s %-15s\n" "${elapsed}s" "$consumers" "$lag"
        
        sleep 10
    done
    
    echo ""
    log_info "Monitoring complete"
}

function run_test() {
    local mode=$1
    local rate=$2
    local duration=$3
    
    echo "=========================================="
    echo "Kafka Auto-Scaling Test"
    echo "=========================================="
    echo ""
    
    # Check environment
    check_environment
    
    # Get initial state
    local initial_consumers=$(get_consumer_count)
    local initial_lag=$(get_consumer_lag)
    
    log_info "Initial state:"
    log_info "  Consumers: $initial_consumers"
    log_info "  Lag: $initial_lag"
    echo ""
    
    if [ "$mode" = "stop" ]; then
        stop_load_generation
        exit 0
    fi
    
    # Start load generation
    start_load_generation "$mode" "$rate" "$duration"
    
    # Wait a bit for load to start
    sleep 5
    
    # Monitor scaling
    monitor_scaling "$duration"
    
    # Get final state
    local final_consumers=$(get_consumer_count)
    local final_lag=$(get_consumer_lag)
    
    echo ""
    log_info "Final state:"
    log_info "  Consumers: $final_consumers"
    log_info "  Lag: $final_lag"
    echo ""
    
    # Summary
    echo "=========================================="
    echo "Test Summary"
    echo "=========================================="
    echo "Initial consumers: $initial_consumers"
    echo "Final consumers:   $final_consumers"
    echo "Change:           $((final_consumers - initial_consumers))"
    echo ""
    echo "Initial lag:      $initial_lag"
    echo "Final lag:        $final_lag"
    echo "=========================================="
    
    if [ $final_consumers -gt $initial_consumers ]; then
        log_info "✓ Scale-up detected!"
    elif [ $final_consumers -lt $initial_consumers ]; then
        log_info "✓ Scale-down detected!"
    else
        log_warn "No scaling occurred"
    fi
}

# Main execution
case "$MODE" in
    help|--help|-h)
        show_usage
        exit 0
        ;;
    spike|sustained|wave|burst|ramp|stop)
        run_test "$MODE" "$RATE" "$DURATION"
        ;;
    *)
        log_error "Unknown mode: $MODE"
        show_usage
        exit 1
        ;;
esac
