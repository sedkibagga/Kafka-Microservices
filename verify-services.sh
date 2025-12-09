#!/bin/bash

OUTPUT_FILE="/tmp/service-test-result.txt"

{
    echo "===== Service Test Results ====="
    echo "Date: $(date)"
    echo ""

    # Check Order Service
    echo "1. Checking Order Service (port 8081)..."
    if timeout 3 curl -s http://localhost:8081/actuator/health > /dev/null 2>&1; then
        echo "   ✓ Order service is RUNNING"

        echo ""
        echo "2. Creating test order..."
        RESPONSE=$(curl -s -X POST http://localhost:8081/api/orders \
          -H "Content-Type: application/json" \
          -d '{"productName":"Laptop","quantity":2,"price":999.99,"customerEmail":"customer@example.com"}')

        if [ -n "$RESPONSE" ]; then
            echo "   ✓ Order created successfully!"
            echo "   Response: $RESPONSE"
        else
            echo "   ✗ Failed to create order"
        fi
    else
        echo "   ✗ Order service is NOT running"
    fi

    echo ""

    # Check Inventory Service
    echo "3. Checking Inventory Service (port 8082)..."
    if timeout 3 curl -s http://localhost:8082/actuator/health > /dev/null 2>&1; then
        echo "   ✓ Inventory service is RUNNING"
    else
        echo "   ✗ Inventory service is NOT running"
    fi

    echo ""
    echo "4. Checking Docker containers..."
    docker ps --format "table {{.Names}}\t{{.Status}}" | grep -E "(kafka|postgres|mongo)"

    echo ""
    echo "===== End of Test ====="

} > "$OUTPUT_FILE" 2>&1

cat "$OUTPUT_FILE"

