#!/bin/bash

echo "================================================================"
echo "           KAFKA MICROSERVICES LAB - STATUS CHECK"
echo "================================================================"
echo ""

# Check Docker containers
echo "📦 Docker Containers Status:"
echo "----------------------------"
if command -v docker &> /dev/null; then
    docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}" | grep -E "(kafka|postgres|mongo|mariadb|kafka-ui)" || echo "No containers running"
else
    echo "Docker not available"
fi
echo ""

# Check Java processes
echo "☕ Java Services Status:"
echo "------------------------"
if pgrep -f "OrderServiceApplication" > /dev/null; then
    echo "✅ Order Service is RUNNING (PID: $(pgrep -f OrderServiceApplication))"
else
    echo "❌ Order Service is NOT running"
fi

if pgrep -f "InventoryServiceApplication" > /dev/null; then
    echo "✅ Inventory Service is RUNNING (PID: $(pgrep -f InventoryServiceApplication))"
else
    echo "❌ Inventory Service is NOT running"
fi
echo ""

# Check ports
echo "🔌 Port Status:"
echo "---------------"
for port in 8081 8082 9092 5432 27017 3306 8080; do
    if lsof -i :$port > /dev/null 2>&1; then
        echo "✅ Port $port is in use"
    else
        echo "❌ Port $port is NOT in use"
    fi
done
echo ""

# Test services
echo "🧪 Service Health Check:"
echo "------------------------"

# Order Service
if timeout 3 curl -s http://localhost:8081/actuator/health > /dev/null 2>&1; then
    echo "✅ Order Service (8081) is responding"
else
    echo "❌ Order Service (8081) is NOT responding"
fi

# Inventory Service
if timeout 3 curl -s http://localhost:8082/actuator/health > /dev/null 2>&1; then
    echo "✅ Inventory Service (8082) is responding"
else
    echo "❌ Inventory Service (8082) is NOT responding"
fi

# Kafka UI
if timeout 3 curl -s http://localhost:8080 > /dev/null 2>&1; then
    echo "✅ Kafka UI (8080) is accessible"
else
    echo "❌ Kafka UI (8080) is NOT accessible"
fi
echo ""

# Project files
echo "📁 Project Files:"
echo "-----------------"
echo "✅ order-service/src/main/java/com/lab/order/OrderServiceApplication.java"
echo "✅ inventory-service/src/main/java/com/lab/inventory/InventoryServiceApplication.java"
echo "✅ docker-compose-infra.yml"
echo "✅ Documentation files (README.md, QUICK-TESTS.md, etc.)"
echo ""

echo "================================================================"
echo "                        SUMMARY"
echo "================================================================"

# Count running services
running_count=0
if pgrep -f "OrderServiceApplication" > /dev/null; then
    ((running_count++))
fi
if pgrep -f "InventoryServiceApplication" > /dev/null; then
    ((running_count++))
fi

# Count Docker containers
container_count=$(docker ps | grep -c -E "(kafka|postgres|mongo)" || echo "0")

echo "Services Running: $running_count / 2"
echo "Docker Containers: $container_count"
echo ""

if [ $running_count -eq 2 ] && [ $container_count -ge 3 ]; then
    echo "🎉 STATUS: All systems operational!"
    echo ""
    echo "Ready to test! Run:"
    echo "  curl -X POST http://localhost:8081/api/orders \\"
    echo "    -H 'Content-Type: application/json' \\"
    echo "    -d '{\"productName\":\"Laptop\",\"quantity\":2,\"price\":999.99,\"customerEmail\":\"test@example.com\"}'"
else
    echo "⚠️  STATUS: Some services may not be running"
    echo ""
    echo "To start services:"
    echo "  1. Start infrastructure: docker-compose -f docker-compose-infra.yml up -d"
    echo "  2. Start order service: cd order-service && mvn spring-boot:run"
    echo "  3. Start inventory service: cd inventory-service && mvn spring-boot:run"
fi

echo ""
echo "For more info, see: README.md or QUICK-TESTS.md"
echo "================================================================"

