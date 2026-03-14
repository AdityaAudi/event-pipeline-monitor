#!/bin/bash
# ─────────────────────────────────────────────────────────────
# Quick Start — Event Pipeline Monitor
# Run this script to get everything up in one command.
# ─────────────────────────────────────────────────────────────

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
RED='\033[0;31m'
NC='\033[0m'

echo -e "${BLUE}"
echo "  ____  _            _ _             __  __             _ _"
echo " |  _ \(_)_ __   ___| (_)_ __   ___|  \/  | ___  _ __ (_) |_ ___  _ __"
echo " | |_) | | '_ \ / _ \ | | '_ \ / _ \ |\/| |/ _ \| '_ \| | __/ _ \| '__|"
echo " |  __/| | |_) |  __/ | | | | |  __/ |  | | (_) | | | | | || (_) | |"
echo " |_|   |_| .__/ \___|_|_|_| |_|\___|_|  |_|\___/|_| |_|_|\__\___/|_|"
echo "          |_|"
echo -e "${NC}"
echo -e "${YELLOW}Event Pipeline Monitor — Quick Start${NC}\n"

# Check prerequisites
echo "Checking prerequisites..."

if ! command -v docker &>/dev/null; then
  echo -e "${RED}✗ Docker not found. Install Docker Desktop first.${NC}"
  exit 1
fi
echo -e "${GREEN}✓ Docker found${NC}"

if ! command -v python3 &>/dev/null; then
  echo -e "${RED}✗ Python 3 not found.${NC}"
  exit 1
fi
echo -e "${GREEN}✓ Python 3 found${NC}"

# Create .env from example
if [ ! -f .env ]; then
  cp .env.example .env
  echo -e "${GREEN}✓ Created .env from .env.example${NC}"
else
  echo -e "${GREEN}✓ .env already exists${NC}"
fi

# Install Python dependencies
echo -e "\nInstalling Python dependencies..."
pip install -r requirements.txt -q
echo -e "${GREEN}✓ Dependencies installed${NC}"

# Start LocalStack
echo -e "\nStarting LocalStack..."
docker-compose up -d localstack
echo "Waiting for LocalStack to be healthy..."
for i in $(seq 1 30); do
  if curl -sf http://localhost:4566/_localstack/health > /dev/null 2>&1; then
    echo -e "${GREEN}✓ LocalStack is ready${NC}"
    break
  fi
  echo "  Waiting... ($i/30)"
  sleep 3
done

# Bootstrap AWS resources
echo -e "\nBootstrapping AWS resources..."
python scripts/bootstrap.py
echo -e "${GREEN}✓ AWS resources created${NC}"

# Start the monitor
echo -e "\n${YELLOW}Starting the monitor...${NC}"
echo -e "${BLUE}"
echo "  Dashboard:  http://localhost:8000"
echo "  API Docs:   http://localhost:8000/docs"
echo "  Metrics:    http://localhost:8000/metrics/summary"
echo -e "${NC}"
echo -e "${YELLOW}Press Ctrl+C to stop${NC}\n"

uvicorn src.main:app --reload --port 8000
