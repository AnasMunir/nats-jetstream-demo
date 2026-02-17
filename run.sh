#!/bin/bash

# NATS Demo Pipeline Runner
# ==========================
# This script runs the complete RingCentral -> Fireflies processing pipeline

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}============================================${NC}"
echo -e "${BLUE}  NATS JetStream Pipeline Runner${NC}"
echo -e "${BLUE}============================================${NC}"
echo ""

# Check if Docker is running
check_docker() {
    if ! docker info > /dev/null 2>&1; then
        echo -e "${RED}Error: Docker is not running!${NC}"
        echo ""
        echo "Please start Docker first, then run this script again."
        exit 1
    fi
    echo -e "${GREEN}Docker is running${NC}"
}

# Check if NATS container is running
check_nats() {
    if ! docker ps --format '{{.Names}}' | grep -q '^nats$'; then
        echo -e "${YELLOW}NATS container is not running. Starting it...${NC}"
        docker-compose up -d
        echo -e "${YELLOW}Waiting for NATS to be ready (2 seconds)...${NC}"
        sleep 2
    fi
    echo -e "${GREEN}NATS is running${NC}"
}

# Start a service in background
start_service() {
    local name=$1
    local file=$2
    echo -e "${BLUE}Starting $name...${NC}"
    bun run "$file" &
    sleep 1
}

# Main execution
main() {
    echo -e "${YELLOW}Step 1: Checking Docker...${NC}"
    check_docker
    echo ""

    echo -e "${YELLOW}Step 2: Checking NATS...${NC}"
    check_nats
    echo ""

    echo -e "${YELLOW}Step 3: Starting consumers...${NC}"
    echo "(Press Ctrl+C to stop all services)"
    echo ""

    # Start consumers first (they wait for messages)
    start_service "Checker" "checker.ts"
    start_service "Downloader" "downloader.ts"
    start_service "S3 Uploader" "s3-uploader.ts"
    start_service "Fireflies Processor" "fireflies-processor.ts"

    echo ""
    echo -e "${YELLOW}Step 4: Starting producer (webhook simulator)...${NC}"
    sleep 2

    # Run the producer (generates events)
    bun run webhook-producer.ts

    echo ""
    echo -e "${GREEN}Producer finished. Consumers are processing messages...${NC}"
    echo -e "${YELLOW}Press Ctrl+C to stop all services${NC}"

    # Wait for all background jobs
    wait
}

# Cleanup on exit
cleanup() {
    echo ""
    echo -e "${YELLOW}Stopping all services...${NC}"
    pkill -P $$ 2>/dev/null || true
    echo -e "${GREEN}Done!${NC}"
}

trap cleanup EXIT INT TERM

# Run main
main
