# Quick Start Guide

## 1. Start Infrastructure (30 seconds)

```bash
cd /home/amer/Desktop/TP5-AOS/kafka-microservices
docker-compose -f docker-compose-infra.yml up -d
sleep 30
```

## 2. Start Services (30 seconds)

```bash
./run-all-services.sh
```

Wait for services to start (logs in `logs/` directory)

## 3. Create Test Order

### Option 1: Using Swagger UI (Recommended)
1. Open http://localhost:8081/swagger-ui.html
2. Find "POST /api/orders" endpoint
3. Click "Try it out"
4. Use this example JSON:
```json
{
  "productName": "Laptop",
  "quantity": 2,
  "price": 1299.99,
  "customerEmail": "test@example.com"
}
```
5. Click "Execute"

### Option 2: Using curl
```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productName": "Laptop",
    "quantity": 2,
    "price": 1299.99,
    "customerEmail": "test@example.com"
  }'
```

## 5. Verify Everything Works

**Check Kafka UI:**
```bash
open http://localhost:8080  # or visit in browser
```

**Check Health:**
```bash
curl http://localhost:8081/actuator/health
curl http://localhost:8082/actuator/health
curl http://localhost:8083/actuator/health
```

**Check Databases:**
```bash
# Orders in PostgreSQL
docker exec -it postgres-order psql -U postgres -d orderdb -c "SELECT * FROM orders;"

# Inventory in MongoDB
docker exec -it mongodb-inventory mongosh -u admin -p admin --authenticationDatabase admin \
  --eval "use inventorydb; db.inventory.find().pretty()"

# Notifications in MariaDB
docker exec -it mariadb-notification mysql -u notifuser -pnotifpass notificationdb \
  -e "SELECT * FROM notifications;"
```


## URLs

### Web Interfaces
- Kafka UI: http://localhost:8080

### Services
- Order Service: http://localhost:8081
- Inventory Service: http://localhost:8082
- Notification Service: http://localhost:8083

### Swagger API Documentation
- Order Service Swagger: http://localhost:8081/swagger-ui.html
- Inventory Service Swagger: http://localhost:8082/swagger-ui.html
- Notification Service Swagger: http://localhost:8083/swagger-ui.html

## Stop Everything

```bash
pkill -f 'spring-boot'
docker-compose -f docker-compose-infra.yml down
```

## Test Scenarios

### Test Partitioning (Same Customer)
```bash
for i in {1..5}; do
  curl -X POST http://localhost:8081/api/orders \
    -H "Content-Type: application/json" \
    -d "{\"productName\":\"Product $i\",\"quantity\":$i,\"price\":99.99,\"customerEmail\":\"same@example.com\"}"
  sleep 1
done
```
All messages go to same partition (check Kafka UI)

### Test Error Handling (DLQ)
```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{"productName":"Bad","quantity":-5,"price":99.99,"customerEmail":"error@example.com"}'
```
Check DLQ topic `order-events-dlq` in Kafka UI

## Troubleshooting

```bash
# Check infrastructure
./check-status.sh

# Check service health
./verify-services.sh

# View logs
tail -f logs/order-service.log
tail -f logs/inventory-service.log
tail -f logs/notification-service.log
```

