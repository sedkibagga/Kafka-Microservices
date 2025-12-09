# Kafka Microservices Lab

Complete implementation of event-driven microservices architecture with Apache Kafka.

## Overview

Three microservices demonstrating Kafka producer-consumer patterns:
- **Order Service** (Port 8081) - PostgreSQL - Producer
- **Inventory Service** (Port 8082) - MongoDB - Consumer  
- **Notification Service** (Port 8083) - MariaDB - Consumer

## Quick Start

```bash
# 1. Start infrastructure (Kafka, databases)
docker-compose -f docker-compose-infra.yml up -d
sleep 30

# 2. Run all services
./run-all-services.sh

# 3. Test by creating an order (see below)
```

## Manual Start

```bash
# Build services
mvn clean package -DskipTests -f order-service/pom.xml
mvn clean package -DskipTests -f inventory-service/pom.xml
mvn clean package -DskipTests -f notification-service/pom.xml

# Run services (separate terminals)
cd order-service && mvn spring-boot:run
cd inventory-service && mvn spring-boot:run
cd notification-service && mvn spring-boot:run
```

## Test Order Creation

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

## Access Points

### Web Interfaces
- **Kafka UI**: http://localhost:8080

### Services
- **Order Service**: http://localhost:8081
- **Inventory Service**: http://localhost:8082
- **Notification Service**: http://localhost:8083

### Swagger API Documentation
- **Order Service Swagger**: http://localhost:8081/swagger-ui.html
- **Inventory Service Swagger**: http://localhost:8082/swagger-ui.html
- **Notification Service Swagger**: http://localhost:8083/swagger-ui.html

### Health Endpoints
- **Order**: http://localhost:8081/actuator/health
- **Inventory**: http://localhost:8082/actuator/health
- **Notification**: http://localhost:8083/actuator/health

## Verify Data

```bash
# PostgreSQL (Orders)
docker exec -it postgres-order psql -U postgres -d orderdb -c "SELECT * FROM orders;"

# MongoDB (Inventory)
docker exec -it mongodb-inventory mongosh -u admin -p admin --authenticationDatabase admin \
  --eval "use inventorydb; db.inventory.find().pretty()"

# MariaDB (Notifications)
docker exec -it mariadb-notification mysql -u notifuser -pnotifpass notificationdb \
  -e "SELECT * FROM notifications;"
```

## Architecture

```
Client → Order Service (PostgreSQL) → Kafka → Inventory Service (MongoDB)
                                            → Notification Service (MariaDB)
```

## Features

✅ Event-driven architecture with Kafka  
✅ 3 independent microservices  
✅ 3 different databases (PostgreSQL, MongoDB, MariaDB)  
✅ Partitioning (3 partitions, email as key)  
✅ Dead Letter Queue (DLQ) for error handling  
✅ Manual acknowledgment in inventory service  
✅ Health monitoring with Actuator  
✅ Kafka UI for visualization  
✅ Swagger/OpenAPI documentation for all services  

## Stop Services

```bash
# Stop microservices
pkill -f 'spring-boot'

# Stop infrastructure
docker-compose -f docker-compose-infra.yml down
```

## Scripts

- `run-all-services.sh` - Build and start all services
- `check-status.sh` - Check infrastructure status
- `verify-services.sh` - Verify service health

## Configuration

### Kafka Topics
- `order-events` - 3 partitions
- `order-events-dlq` - Dead Letter Queue

### Consumer Groups
- `inventory-service-group`
- `notification-service-group`

### Ports
- 8081: Order Service
- 8082: Inventory Service  
- 8083: Notification Service
- 8080: Kafka UI
- 9092: Kafka
- 5432: PostgreSQL
- 27017: MongoDB
- 3306: MariaDB

## Troubleshooting

**Services won't start:**
```bash
./check-status.sh
docker ps
docker logs kafka
```

**Consumer not receiving messages:**
- Check Kafka UI at http://localhost:8080
- Verify consumer group IDs are unique
- Check service logs in `logs/` directory

**Database connection errors:**
```bash
docker ps | grep -E "postgres|mongo|mariadb"
docker logs postgres-order
```

## Documentation

- **[lab.md](lab.md)** - Complete lab instructions with theory
- **[QUICKSTART.md](QUICKSTART.md)** - Quick reference guide

## Requirements

- Java 17+
- Maven 3.8+
- Docker & Docker Compose
- 4GB+ RAM

