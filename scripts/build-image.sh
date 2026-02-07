#!/bin/bash
#
# Build and push container images for Kafka auto-scaling POC
#

set -e

# Configuration
REGISTRY="${REGISTRY:-quay.io}"
ORG="${ORG:-vishalsde2020}"
VERSION="${VERSION:-latest}"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

function log_info() {
    echo -e "${GREEN}[INFO]${NC} $1"
}

function log_warn() {
    echo -e "${YELLOW}[WARN]${NC} $1"
}

function log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

function check_requirements() {
    log_info "Checking requirements..."
    
    if ! command -v docker &> /dev/null; then
        log_error "Docker is not installed"
        exit 1
    fi
    
    if ! docker info &> /dev/null; then
        log_error "Docker daemon is not running"
        exit 1
    fi
    
    log_info "Requirements check passed"
}

function build_image() {
    local dockerfile=$1
    local image_name=$2
    local context=${3:-.}
    
    log_info "Building image: ${image_name}"
    
    docker build \
        -f "${dockerfile}" \
        -t "${REGISTRY}/${ORG}/${image_name}:${VERSION}" \
        -t "${REGISTRY}/${ORG}/${image_name}:latest" \
        "${context}"
    
    if [ $? -eq 0 ]; then
        log_info "Successfully built ${image_name}"
    else
        log_error "Failed to build ${image_name}"
        exit 1
    fi
}

function push_image() {
    local image_name=$1
    
    log_info "Pushing image: ${image_name}"
    
    docker push "${REGISTRY}/${ORG}/${image_name}:${VERSION}"
    docker push "${REGISTRY}/${ORG}/${image_name}:latest"
    
    if [ $? -eq 0 ]; then
        log_info "Successfully pushed ${image_name}"
    else
        log_error "Failed to push ${image_name}"
        exit 1
    fi
}

function main() {
    echo "=========================================="
    echo "Kafka Auto-Scaling POC - Image Builder"
    echo "=========================================="
    echo ""
    echo "Registry: ${REGISTRY}"
    echo "Organization: ${ORG}"
    echo "Version: ${VERSION}"
    echo ""
    
    # Check requirements
    check_requirements
    
    # Parse command line arguments
    BUILD_ONLY=false
    IMAGES=("consumer" "producer" "autoscaler")
    
    while [[ $# -gt 0 ]]; do
        case $1 in
            --build-only)
                BUILD_ONLY=true
                shift
                ;;
            --image)
                IMAGES=("$2")
                shift 2
                ;;
            --registry)
                REGISTRY="$2"
                shift 2
                ;;
            --org)
                ORG="$2"
                shift 2
                ;;
            --version)
                VERSION="$2"
                shift 2
                ;;
            --help)
                echo "Usage: $0 [OPTIONS]"
                echo ""
                echo "Options:"
                echo "  --build-only        Only build images, don't push"
                echo "  --image IMAGE       Build specific image (consumer|producer|autoscaler)"
                echo "  --registry REGISTRY Container registry (default: quay.io)"
                echo "  --org ORG          Organization name (default: vishalsde2020)"
                echo "  --version VERSION  Image version tag (default: latest)"
                echo "  --help             Show this help message"
                echo ""
                echo "Environment Variables:"
                echo "  REGISTRY           Container registry"
                echo "  ORG               Organization name"
                echo "  VERSION           Image version tag"
                exit 0
                ;;
            *)
                log_error "Unknown option: $1"
                echo "Use --help for usage information"
                exit 1
                ;;
        esac
    done
    
    # Build images
    for image in "${IMAGES[@]}"; do
        case $image in
            consumer)
                build_image "Dockerfile.consumer" "kafka-consumer" "."
                ;;
            producer)
                build_image "Dockerfile.producer" "kafka-producer" "."
                ;;
            autoscaler)
                build_image "Dockerfile.autoscaler" "kafka-autoscaler" "."
                ;;
            *)
                log_warn "Unknown image: $image (skipping)"
                ;;
        esac
    done
    
    # Push images if not build-only
    if [ "$BUILD_ONLY" = false ]; then
        log_info "Authenticating with registry..."
        docker login "${REGISTRY}"
        
        for image in "${IMAGES[@]}"; do
            case $image in
                consumer)
                    push_image "kafka-consumer"
                    ;;
                producer)
                    push_image "kafka-producer"
                    ;;
                autoscaler)
                    push_image "kafka-autoscaler"
                    ;;
            esac
        done
    else
        log_warn "Skipping push (--build-only specified)"
    fi
    
    echo ""
    log_info "Build process completed successfully!"
    echo ""
    echo "Images built:"
    for image in "${IMAGES[@]}"; do
        case $image in
            consumer|producer|autoscaler)
                echo "  - ${REGISTRY}/${ORG}/kafka-${image}:${VERSION}"
                ;;
        esac
    done
}

# Run main function
main "$@"
