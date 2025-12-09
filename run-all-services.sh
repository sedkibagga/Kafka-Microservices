#!/bin/bash

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

echo -e "${YELLOW}======================================${NC}"
echo -e "${YELLOW}  Running All Microservices${NC}"
echo -e "${YELLOW}======================================${NC}"

# Check if infrastructure is running
echo -e "\n${YELLOW}Checking infrastructure...${NC}"
if ! docker ps | grep -q kafka; then
    echo -e "${RED}Error: Kafka is not running!${NC}"
    echo -e "Please run: docker-compose -f docker-compose-infra.yml up -d"
    exit 1
fi

# Build all services
echo -e "\n${YELLOW}Building all services...${NC}"

echo -e "${GREEN}Building order-service...${NC}"
cd order-service && mvn clean package -DskipTests > /dev/null 2>&1
if [ $? -ne 0 ]; then
    echo -e "${RED}Failed to build order-service${NC}"
    exit 1
fi

echo -e "${GREEN}Building inventory-service...${NC}"
cd ../inventory-service && mvn clean package -DskipTests > /dev/null 2>&1
if [ $? -ne 0 ]; then
    echo -e "${RED}Failed to build inventory-service${NC}"
    exit 1
fi

echo -e "${GREEN}Building notification-service...${NC}"
cd ../notification-service && mvn clean package -DskipTests > /dev/null 2>&1
if [ $? -ne 0 ]; then
    echo -e "${RED}Failed to build notification-service${NC}"
    exit 1
fi

cd ..

echo -e "\n${GREEN}All services built successfully!${NC}"
echo -e "\n${YELLOW}Starting services...${NC}"
echo -e "${YELLOW}You can stop all services with: pkill -f 'spring-boot'${NC}\n"

# Start services in background with output to log files
mkdir -p logs

echo -e "${GREEN}Starting order-service on port 8081...${NC}"
cd order-service && mvn spring-boot:run > ../logs/order-service.log 2>&1 &
ORDER_PID=$!

sleep 5

echo -e "${GREEN}Starting inventory-service on port 8082...${NC}"
cd ../inventory-service && mvn spring-boot:run > ../logs/inventory-service.log 2>&1 &
INVENTORY_PID=$!

sleep 5

echo -e "${GREEN}Starting notification-service on port 8083...${NC}"
cd ../notification-service && mvn spring-boot:run > ../logs/notification-service.log 2>&1 &
NOTIFICATION_PID=$!

cd ..

echo -e "\n${GREEN}All services started!${NC}"
echo -e "\nService URLs:"
echo -e "  Order Service: http://localhost:8081"
echo -e "  Inventory Service: http://localhost:8082"
echo -e "  Notification Service: http://localhost:8083"
echo -e "  Kafka UI: http://localhost:8080"
echo -e "\nHealth Check URLs:"
echo -e "  Order Service Health: http://localhost:8081/actuator/health"
echo -e "  Inventory Service Health: http://localhost:8082/actuator/health"
echo -e "  Notification Service Health: http://localhost:8083/actuator/health"
echo -e "\nLogs are being written to:"
echo -e "  logs/order-service.log"
echo -e "  logs/inventory-service.log"
echo -e "  logs/notification-service.log"
echo -e "\n${YELLOW}Waiting 30 seconds for services to start...${NC}"
sleep 30

echo -e "\n${YELLOW}Checking service health...${NC}"
./verify-services.sh

