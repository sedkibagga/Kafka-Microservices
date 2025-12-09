# Kafka Microservices Lab - Service Oriented Architecture

## Lab Overview

### Learning Objectives

By completing this lab, you will:
- Understand Service-Oriented Architecture (SOA) principles
- Learn Apache Kafka fundamentals and advanced features
- Implement event-driven microservices
- Work with multiple database technologies
- Master Docker containerization for microservices

### Lab Structure

This lab is divided into three progressive parts:

- **Part 1 (Beginner)**: Basic Kafka Producer-Consumer Pattern
- **Part 2 (Intermediate)**: Event-Driven Architecture with Multiple Consumers
- **Part 3 (Advanced)**: Advanced Kafka Features (Partitioning, Transactions, Error Handling)

---

## Prerequisites

### Required Software

1. **Java Development Kit (JDK) 17+**
2. **Maven 3.8+**
3. **Docker & Docker Compose**
4. **Git**
5. **IDE** (IntelliJ IDEA, Eclipse, or VS Code)
6. **Postman or cURL** (for API testing)

### Required Knowledge

- Basic Java programming
- Understanding of REST APIs
- Basic SQL and NoSQL concepts
- Command line basics

---

## Architecture Overview

```
┌─────────────────┐         ┌──────────────┐         ┌────────────────────┐
│  Order Service  │────────▶│    Kafka     │────────▶│ Inventory Service  │
│  (PostgreSQL)   │         │   (Topics)   │         │    (MongoDB)       │
└─────────────────┘         └──────────────┘         └────────────────────┘
                                    │
                                    │
                                    ▼
                            ┌────────────────────┐
                            │Notification Service│
                            │    (MariaDB)       │
                            └────────────────────┘
```

---

## Part 1: Basic Kafka Producer-Consumer Pattern

### 🎯 Learning Goals

- Understand Kafka topics, producers, and consumers
- Implement a basic producer-consumer pattern
- Work with PostgreSQL and MongoDB
- Containerize services with Docker

### 📚 Theory: Kafka Fundamentals

#### What is Apache Kafka?

Apache Kafka is a distributed event streaming platform capable of handling trillions of events per day. It's used for:
- Building real-time streaming data pipelines
- Building real-time streaming applications
- Decoupling data producers from data consumers

#### Core Concepts

**1. Topics**
- A category or feed name to which records are published
- Multi-subscriber: a topic can have zero, one, or many consumers
- Example: `order-events`, `inventory-updates`

**2. Producers**
- Applications that publish (write) data to topics
- Producers send records to Kafka brokers
- Can specify which partition to send data to

**3. Consumers**
- Applications that subscribe to (read) topics
- Pull data from Kafka brokers
- Track their position (offset) in each partition

**4. Brokers**
- Kafka servers that store data and serve clients
- A Kafka cluster consists of multiple brokers

**5. Messages/Records**
- Unit of data in Kafka
- Consists of: key, value, timestamp, headers

#### Why Use Kafka for Microservices?

**Decoupling**: Services don't need to know about each other  
**Scalability**: Easy to add new consumers  
**Reliability**: Messages are persisted and replicated  
**Asynchronous**: Non-blocking communication  
**Event Sourcing**: Complete audit trail of all events

---

### Part 0 — Start Kafka (KRaft) + Databases (Docker)

### 0.2 Recommended docker-compose (single file for the lab)

The following `docker-compose.yml` snippet will run Kafka (KRaft mode), Postgres, MongoDB, and MariaDB. Save it at repository root.

```bash
mkdir -p ~/kafka-microservices
cd ~/kafka-microservices
```

Create `docker-compose-infra.yml`:

```yaml
version: '3.8'

services:
  kafka:
    image: apache/kafka:3.7.0
    container_name: kafka
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:29092,CONTROLLER://:9093,EXTERNAL://:9092
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,EXTERNAL://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_NUM_PARTITIONS: 3
    ports: [9092:9092]

  postgres:
    image: postgres:15
    container_name: postgres-order
    environment:
      POSTGRES_DB: orderdb
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    ports:
      - "5432:5432"
    volumes:
      - postgres-data:/var/lib/postgresql/data

  mongodb:
    image: mongo:7.0
    container_name: mongodb-inventory
    environment:
      MONGO_INITDB_ROOT_USERNAME: admin
      MONGO_INITDB_ROOT_PASSWORD: admin
      MONGO_INITDB_DATABASE: inventorydb
    ports:
      - "27017:27017"
    volumes:
      - mongo-data:/data/db

volumes:
  postgres-data:
  mongo-data:
```

Start the infrastructure:

```bash
docker-compose -f docker-compose-infra.yml up -d
```

Verify all containers are running:

```bash
docker ps
```

---

#### Step 2: Create Order Service (Producer)

**2.1 Create Maven Project**

```bash
mkdir -p order-service/src/main/java/com/lab/order
cd order-service
```

Create `pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
    </parent>

    <groupId>com.lab</groupId>
    <artifactId>order-service</artifactId>
    <version>1.0.0</version>

    <properties>
        <java.version>17</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-jpa</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>org.postgresql</groupId>
            <artifactId>postgresql</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

**2.2 Create Application Configuration**

Create `src/main/resources/application.yml`:

```yaml
server:
  port: 8081

spring:
  application:
    name: order-service
  
  datasource:
    url: jdbc:postgresql://localhost:5432/orderdb
    username: postgres
    password: postgres
    driver-class-name: org.postgresql.Driver
  
  jpa:
    hibernate:
      ddl-auto: update
    show-sql: true
    properties:
      hibernate:
        dialect: org.hibernate.dialect.PostgreSQLDialect

  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
      properties:
        spring.json.add.type.headers: false

kafka:
  topic:
    order-events: order-events
```

**2.3 Create Entity Class**

Create `src/main/java/com/lab/order/model/Order.java`:

```java
package com.lab.order.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.LocalDateTime;

@Entity
@Table(name = "orders")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Order {
    
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    @Column(nullable = false)
    private String productName;
    
    @Column(nullable = false)
    private Integer quantity;
    
    @Column(nullable = false)
    private Double price;
    
    @Column(nullable = false)
    private String customerEmail;
    
    @Column(nullable = false)
    private String status; // PENDING, CONFIRMED, FAILED
    
    @Column(nullable = false)
    private LocalDateTime createdAt;
    
    @PrePersist
    protected void onCreate() {
        createdAt = LocalDateTime.now();
        if (status == null) {
            status = "PENDING";
        }
    }
}
```

**2.4 Create Repository**

Create `src/main/java/com/lab/order/repository/OrderRepository.java`:

```java
package com.lab.order.repository;

import com.lab.order.model.Order;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface OrderRepository extends JpaRepository<Order, Long> {
}
```

**2.5 Create DTO**

Create `src/main/java/com/lab/order/dto/OrderDTO.java`:

```java
package com.lab.order.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderDTO {
    private String productName;
    private Integer quantity;
    private Double price;
    private String customerEmail;
}
```

Create `src/main/java/com/lab/order/dto/OrderEventDTO.java`:

```java
package com.lab.order.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderEventDTO {
    private Long orderId;
    private String productName;
    private Integer quantity;
    private String customerEmail;
    private String eventType; // ORDER_CREATED, ORDER_UPDATED
}
```

**2.6 Create Kafka Producer Service**

Create `src/main/java/com/lab/order/service/OrderService.java`:

```java
package com.lab.order.service;

import com.lab.order.dto.OrderDTO;
import com.lab.order.dto.OrderEventDTO;
import com.lab.order.model.Order;
import com.lab.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {
    
    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, OrderEventDTO> kafkaTemplate;
    
    @Value("${kafka.topic.order-events}")
    private String orderEventsTopic;
    
    @Transactional
    public Order createOrder(OrderDTO orderDTO) {
        // Save order to database
        Order order = new Order();
        order.setProductName(orderDTO.getProductName());
        order.setQuantity(orderDTO.getQuantity());
        order.setPrice(orderDTO.getPrice());
        order.setCustomerEmail(orderDTO.getCustomerEmail());
        
        Order savedOrder = orderRepository.save(order);
        log.info("Order saved to database: {}", savedOrder.getId());
        
        // Publish event to Kafka
        OrderEventDTO event = new OrderEventDTO(
            savedOrder.getId(),
            savedOrder.getProductName(),
            savedOrder.getQuantity(),
            savedOrder.getCustomerEmail(),
            "ORDER_CREATED"
        );
        
        kafkaTemplate.send(orderEventsTopic, event);
        log.info("Order event published to Kafka: {}", event);
        
        return savedOrder;
    }
}
```

**2.7 Create REST Controller**

Create `src/main/java/com/lab/order/controller/OrderController.java`:

```java
package com.lab.order.controller;

import com.lab.order.dto.OrderDTO;
import com.lab.order.model.Order;
import com.lab.order.service.OrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {
    
    private final OrderService orderService;
    
    @PostMapping
    public ResponseEntity<Order> createOrder(@RequestBody OrderDTO orderDTO) {
        Order order = orderService.createOrder(orderDTO);
        return ResponseEntity.status(HttpStatus.CREATED).body(order);
    }
}
```

**2.8 Create Main Application**

Create `src/main/java/com/lab/order/OrderServiceApplication.java`:

```java
package com.lab.order;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OrderServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
```

---

#### Step 3: Create Inventory Service (Consumer)

**3.1 Create Maven Project**

```bash
cd ~/kafka-microservices
mkdir -p inventory-service/src/main/java/com/lab/inventory
cd inventory-service
```

Create `pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
    </parent>

    <groupId>com.lab</groupId>
    <artifactId>inventory-service</artifactId>
    <version>1.0.0</version>

    <properties>
        <java.version>17</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-mongodb</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

**3.2 Create Application Configuration**

Create `src/main/resources/application.yml`:

```yaml
server:
  port: 8082

spring:
  application:
    name: inventory-service
  
  data:
    mongodb:
      host: localhost
      port: 27017
      database: inventorydb
      username: admin
      password: admin
      authentication-database: admin

  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: inventory-service-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "*"

kafka:
  topic:
    order-events: order-events
```

**3.3 Create Document Class**

Create `src/main/java/com/lab/inventory/model/InventoryItem.java`:

```java
package com.lab.inventory.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import java.time.LocalDateTime;

@Document(collection = "inventory")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class InventoryItem {
    
    @Id
    private String id;
    
    private Long orderId;
    private String productName;
    private Integer quantityReserved;
    private String status; // RESERVED, CONFIRMED, RELEASED
    private LocalDateTime createdAt;
    
    public InventoryItem(Long orderId, String productName, Integer quantityReserved) {
        this.orderId = orderId;
        this.productName = productName;
        this.quantityReserved = quantityReserved;
        this.status = "RESERVED";
        this.createdAt = LocalDateTime.now();
    }
}
```

**3.4 Create Repository**

Create `src/main/java/com/lab/inventory/repository/InventoryRepository.java`:

```java
package com.lab.inventory.repository;

import com.lab.inventory.model.InventoryItem;
import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface InventoryRepository extends MongoRepository<InventoryItem, String> {
}
```

**3.5 Create DTO**

Create `src/main/java/com/lab/inventory/dto/OrderEventDTO.java`:

```java
package com.lab.inventory.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderEventDTO {
    private Long orderId;
    private String productName;
    private Integer quantity;
    private String customerEmail;
    private String eventType;
}
```

**3.6 Create Kafka Consumer**

Create `src/main/java/com/lab/inventory/consumer/OrderConsumer.java`:

```java
package com.lab.inventory.consumer;

import com.lab.inventory.dto.OrderEventDTO;
import com.lab.inventory.model.InventoryItem;
import com.lab.inventory.repository.InventoryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderConsumer {
    
    private final InventoryRepository inventoryRepository;
    
    @KafkaListener(topics = "${kafka.topic.order-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void consumeOrderEvent(OrderEventDTO event) {
        log.info("Received order event: {}", event);
        
        if ("ORDER_CREATED".equals(event.getEventType())) {
            // Reserve inventory
            InventoryItem item = new InventoryItem(
                event.getOrderId(),
                event.getProductName(),
                event.getQuantity()
            );
            
            InventoryItem saved = inventoryRepository.save(item);
            log.info("Inventory reserved: {}", saved);
        }
    }
}
```

**3.7 Create Main Application**

Create `src/main/java/com/lab/inventory/InventoryServiceApplication.java`:

```java
package com.lab.inventory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class InventoryServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(InventoryServiceApplication.class, args);
    }
}
```

---

#### Step 4: Build and Run Part 1

**4.1 Build Services**

```bash
# Build Order Service
cd ~/kafka-microservices/order-service
mvn clean package

# Build Inventory Service
cd ~/kafka-microservices/inventory-service
mvn clean package
```

**4.2 Run Services**

```bash
# Terminal 1: Run Order Service
cd ~/kafka-microservices/order-service
mvn spring-boot:run

# Terminal 2: Run Inventory Service
cd ~/kafka-microservices/inventory-service
mvn spring-boot:run
```

**4.3 Test the System**

Create an order using cURL:

```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productName": "Laptop",
    "quantity": 2,
    "price": 999.99,
    "customerEmail": "customer@example.com"
  }'
```

**4.4 Verify Results**

Check PostgreSQL (Order Service):
```bash
docker exec -it postgres-order psql -U postgres -d orderdb -c "SELECT * FROM orders;"
```

Check MongoDB (Inventory Service):
```bash
docker exec -it mongodb-inventory mongosh -u admin -p admin --authenticationDatabase admin
use inventorydb
db.inventory.find().pretty()
```

---

### Part 1 Checkpoint

You should have:
- Kafka and databases running in Docker
- Order Service saving to PostgreSQL and publishing to Kafka
- Inventory Service consuming from Kafka and saving to MongoDB
- Successfully tested end-to-end flow

**Questions to Consider:**
1. What happens if the Inventory Service is down when an order is created?
2. How does Kafka ensure messages aren't lost?
3. What is the role of the consumer group ID?

---

## Part 2: Event-Driven Architecture with Multiple Consumers

### 🎯 Learning Goals

- Understand consumer groups and parallel processing
- Implement multiple consumers for the same topic
- Work with MariaDB
- Handle multiple event types

### 📚 Theory: Consumer Groups and Event-Driven Architecture

#### Consumer Groups

**What is a Consumer Group?**
- A group of consumers that work together to consume a topic
- Each message is delivered to ONE consumer in the group
- Enables parallel processing and load balancing

**Key Benefits:**
- **Scalability**: Add more consumers to process messages faster
- **Fault Tolerance**: If one consumer fails, others continue
- **Load Balancing**: Kafka distributes partitions among consumers

#### Event-Driven Architecture

**Principles:**
1. **Events as First-Class Citizens**: Everything is an event
2. **Loose Coupling**: Services don't directly depend on each other
3. **Asynchronous Communication**: Non-blocking operations
4. **Event Sourcing**: Complete history of state changes

**Example Flow:**
```
Order Created → [Kafka] → Inventory Service (reserves stock)
                      → Notification Service (sends email)
                      → Analytics Service (tracks metrics)
```

---

### 🛠️ Part 2 Implementation

#### Step 5: Add MariaDB to Infrastructure

Update `docker-compose-infra.yml` to add MariaDB:

```yaml
  mariadb:
    image: mariadb:11.1
    container_name: mariadb-notification
    environment:
      MYSQL_ROOT_PASSWORD: root
      MYSQL_DATABASE: notificationdb
      MYSQL_USER: notifuser
      MYSQL_PASSWORD: notifpass
    ports:
      - "3306:3306"
    volumes:
      - mariadb-data:/var/lib/mysql

volumes:
  postgres-data:
  mongo-data:
  mariadb-data:
```

Restart infrastructure:

```bash
docker-compose -f docker-compose-infra.yml up -d
```

---

#### Step 6: Create Notification Service

**6.1 Create Maven Project**

```bash
cd ~/kafka-microservices
mkdir -p notification-service/src/main/java/com/lab/notification
cd notification-service
```

Create `pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.0</version>
    </parent>

    <groupId>com.lab</groupId>
    <artifactId>notification-service</artifactId>
    <version>1.0.0</version>

    <properties>
        <java.version>17</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-jpa</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>org.mariadb.jdbc</groupId>
            <artifactId>mariadb-java-client</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

**6.2 Create Application Configuration**

Create `src/main/resources/application.yml`:

```yaml
server:
  port: 8083

spring:
  application:
    name: notification-service
  
  datasource:
    url: jdbc:mariadb://localhost:3306/notificationdb
    username: notifuser
    password: notifpass
    driver-class-name: org.mariadb.jdbc.Driver
  
  jpa:
    hibernate:
      ddl-auto: update
    show-sql: true

  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: notification-service-group
      auto-offset-reset: earliest
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.JsonDeserializer
      properties:
        spring.json.trusted.packages: "*"

kafka:
  topic:
    order-events: order-events
```

**6.3 Create Entity**

Create `src/main/java/com/lab/notification/model/Notification.java`:

```java
package com.lab.notification.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.time.LocalDateTime;

@Entity
@Table(name = "notifications")
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Notification {
    
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    @Column(nullable = false)
    private Long orderId;
    
    @Column(nullable = false)
    private String recipientEmail;
    
    @Column(nullable = false)
    private String message;
    
    @Column(nullable = false)
    private String status; // SENT, FAILED
    
    @Column(nullable = false)
    private LocalDateTime sentAt;
    
    @PrePersist
    protected void onCreate() {
        sentAt = LocalDateTime.now();
        if (status == null) {
            status = "SENT";
        }
    }
}
```

**6.4 Create Repository**

Create `src/main/java/com/lab/notification/repository/NotificationRepository.java`:

```java
package com.lab.notification.repository;

import com.lab.notification.model.Notification;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface NotificationRepository extends JpaRepository<Notification, Long> {
}
```

**6.5 Create DTO**

Create `src/main/java/com/lab/notification/dto/OrderEventDTO.java`:

```java
package com.lab.notification.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderEventDTO {
    private Long orderId;
    private String productName;
    private Integer quantity;
    private String customerEmail;
    private String eventType;
}
```

**6.6 Create Kafka Consumer**

Create `src/main/java/com/lab/notification/consumer/OrderNotificationConsumer.java`:

```java
package com.lab.notification.consumer;

import com.lab.notification.dto.OrderEventDTO;
import com.lab.notification.model.Notification;
import com.lab.notification.repository.NotificationRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderNotificationConsumer {
    
    private final NotificationRepository notificationRepository;
    
    @KafkaListener(topics = "${kafka.topic.order-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void consumeOrderEvent(OrderEventDTO event) {
        log.info("Received order event for notification: {}", event);
        
        if ("ORDER_CREATED".equals(event.getEventType())) {
            // Send notification (simulated)
            String message = String.format(
                "Your order #%d for %d x %s has been received and is being processed.",
                event.getOrderId(),
                event.getQuantity(),
                event.getProductName()
            );
            
            Notification notification = new Notification();
            notification.setOrderId(event.getOrderId());
            notification.setRecipientEmail(event.getCustomerEmail());
            notification.setMessage(message);
            
            Notification saved = notificationRepository.save(notification);
            log.info("Notification sent: {}", saved);
        }
    }
}
```

**6.7 Create Main Application**

Create `src/main/java/com/lab/notification/NotificationServiceApplication.java`:

```java
package com.lab.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class NotificationServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
```

---

#### Step 7: Test Part 2

**7.1 Build and Run**

```bash
# Build Notification Service
cd ~/kafka-microservices/notification-service
mvn clean package

# Run all three services
# Terminal 1: Order Service
cd ~/kafka-microservices/order-service && mvn spring-boot:run

# Terminal 2: Inventory Service
cd ~/kafka-microservices/inventory-service && mvn spring-boot:run

# Terminal 3: Notification Service
cd ~/kafka-microservices/notification-service && mvn spring-boot:run
```

**7.2 Create Test Order**

```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productName": "Smartphone",
    "quantity": 1,
    "price": 699.99,
    "customerEmail": "john@example.com"
  }'
```

**7.3 Verify All Services**

Check MariaDB (Notification Service):
```bash
docker exec -it mariadb-notification mysql -u notifuser -pnotifpass notificationdb -e "SELECT * FROM notifications;"
```

---

### Part 2 Checkpoint

You should have:
- Three microservices running simultaneously
- Single order event consumed by TWO different services
- Each service using a different database technology
- Independent consumer groups processing in parallel

**Questions to Consider:**
1. What happens if you add another instance of Inventory Service?
2. How does Kafka ensure both consumers receive the message?
3. What's the difference between consumer groups in Part 1 and Part 2?

---

## Part 3: Advanced Kafka Features

### 🎯 Learning Goals

- Understand partitioning and its benefits
- Implement error handling and dead letter queues
- Use Kafka transactions
- Monitor Kafka with Kafka UI

### 📚 Theory: Advanced Kafka Concepts

#### Partitioning

**What are Partitions?**
- Topics are divided into partitions
- Each partition is an ordered, immutable sequence of records
- Partitions enable parallelism and scalability

**Key Concepts:**
- **Partition Key**: Determines which partition a message goes to
- **Ordering**: Guaranteed within a partition, not across partitions
- **Parallelism**: Each partition can be consumed independently

**Example:**
```
Topic: order-events (3 partitions)
Order 1 (key: user-123) → Partition 0
Order 2 (key: user-456) → Partition 1
Order 3 (key: user-123) → Partition 0 (same user, same partition)
```

#### Error Handling

**Strategies:**
1. **Retry**: Attempt to process the message again
2. **Dead Letter Queue (DLQ)**: Send failed messages to a separate topic
3. **Skip**: Log and continue (use with caution)
4. **Circuit Breaker**: Stop processing if too many failures

#### Kafka Transactions

**ACID Properties:**
- **Atomicity**: All or nothing
- **Consistency**: Valid state transitions
- **Isolation**: Concurrent transactions don't interfere
- **Durability**: Committed data persists

**Use Cases:**
- Exactly-once semantics
- Multi-topic writes
- Database + Kafka atomic operations

---

### 🛠️ Part 3 Implementation

#### Step 8: Add Kafka UI for Monitoring

Update `docker-compose-infra.yml`:

```yaml
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      KAFKA_CLUSTERS_0_ZOOKEEPER: zookeeper:2181
```

Restart:
```bash
docker-compose -f docker-compose-infra.yml up -d
```

Access Kafka UI at: http://localhost:8080

---

#### Step 9: Implement Partitioning in Order Service

**9.1 Update Kafka Configuration**

Modify `order-service/src/main/resources/application.yml`:

```yaml
kafka:
  topic:
    order-events: order-events
    order-events-dlq: order-events-dlq
  partitions: 3
  replication-factor: 1
```

**9.2 Create Topic Configuration**

Create `src/main/java/com/lab/order/config/KafkaTopicConfig.java`:

```java
package com.lab.order.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {
    
    @Value("${kafka.topic.order-events}")
    private String orderEventsTopic;
    
    @Value("${kafka.topic.order-events-dlq}")
    private String orderEventsDlqTopic;
    
    @Value("${kafka.partitions}")
    private int partitions;
    
    @Value("${kafka.replication-factor}")
    private int replicationFactor;
    
    @Bean
    public NewTopic orderEventsTopic() {
        return TopicBuilder.name(orderEventsTopic)
                .partitions(partitions)
                .replicas(replicationFactor)
                .build();
    }
    
    @Bean
    public NewTopic orderEventsDlqTopic() {
        return TopicBuilder.name(orderEventsDlqTopic)
                .partitions(partitions)
                .replicas(replicationFactor)
                .build();
    }
}
```

**9.3 Update Order Service to Use Partition Keys**

Modify `src/main/java/com/lab/order/service/OrderService.java`:

```java
@Transactional
public Order createOrder(OrderDTO orderDTO) {
    Order order = new Order();
    order.setProductName(orderDTO.getProductName());
    order.setQuantity(orderDTO.getQuantity());
    order.setPrice(orderDTO.getPrice());
    order.setCustomerEmail(orderDTO.getCustomerEmail());
    
    Order savedOrder = orderRepository.save(order);
    log.info("Order saved to database: {}", savedOrder.getId());
    
    OrderEventDTO event = new OrderEventDTO(
        savedOrder.getId(),
        savedOrder.getProductName(),
        savedOrder.getQuantity(),
        savedOrder.getCustomerEmail(),
        "ORDER_CREATED"
    );
    
    // Use customer email as partition key for ordering
    String partitionKey = savedOrder.getCustomerEmail();
    kafkaTemplate.send(orderEventsTopic, partitionKey, event);
    log.info("Order event published to Kafka with key: {}", partitionKey);
    
    return savedOrder;
}
```

---

#### Step 10: Implement Error Handling with DLQ

**10.1 Update Inventory Service Configuration**

Modify `inventory-service/src/main/resources/application.yml`:

```yaml
kafka:
  topic:
    order-events: order-events
    order-events-dlq: order-events-dlq

spring:
  kafka:
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
```

**10.2 Create Error Handler**

Create `src/main/java/com/lab/inventory/config/KafkaErrorHandler.java`:

```java
package com.lab.inventory.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class KafkaErrorHandler implements CommonErrorHandler {
    
    private final KafkaTemplate<String, Object> kafkaTemplate;
    
    @Value("${kafka.topic.order-events-dlq}")
    private String dlqTopic;
    
    public KafkaErrorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }
    
    @Override
    public void handleRecord(Exception thrownException, ConsumerRecord<?, ?> record,
                            Consumer<?, ?> consumer, MessageListenerContainer container) {
        log.error("Error processing record: {}", record, thrownException);
        
        // Send to DLQ
        kafkaTemplate.send(dlqTopic, record.key(), record.value());
        log.info("Message sent to DLQ: {}", record);
    }
}
```

**10.3 Update Consumer with Retry Logic**

Modify `src/main/java/com/lab/inventory/consumer/OrderConsumer.java`:

```java
package com.lab.inventory.consumer;

import com.lab.inventory.dto.OrderEventDTO;
import com.lab.inventory.model.InventoryItem;
import com.lab.inventory.repository.InventoryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderConsumer {
    
    private final InventoryRepository inventoryRepository;
    
    @KafkaListener(
        topics = "${kafka.topic.order-events}",
        groupId = "${spring.kafka.consumer.group-id}",
        containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrderEvent(
            @Payload OrderEventDTO event,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {
        
        log.info("Received order event from partition {} offset {}: {}", partition, offset, event);
        
        try {
            if ("ORDER_CREATED".equals(event.getEventType())) {
                // Simulate potential error
                if (event.getQuantity() < 0) {
                    throw new IllegalArgumentException("Invalid quantity: " + event.getQuantity());
                }
                
                InventoryItem item = new InventoryItem(
                    event.getOrderId(),
                    event.getProductName(),
                    event.getQuantity()
                );
                
                InventoryItem saved = inventoryRepository.save(item);
                log.info("Inventory reserved: {}", saved);
                
                // Manual acknowledgment
                acknowledgment.acknowledge();
            }
        } catch (Exception e) {
            log.error("Error processing order event: {}", event, e);
            throw e; // Will trigger error handler
        }
    }
}
```

**10.4 Configure Kafka Listener**

Create `src/main/java/com/lab/inventory/config/KafkaConsumerConfig.java`:

```java
package com.lab.inventory.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;

@Configuration
public class KafkaConsumerConfig {
    
    @Autowired
    private KafkaErrorHandler kafkaErrorHandler;
    
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {
        
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        
        return factory;
    }
}
```

---

#### Step 11: Add Health Checks and Monitoring

**11.1 Add Actuator Dependency**

Add to all service `pom.xml` files:

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
```

**11.2 Configure Actuator**

Add to all `application.yml` files:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      show-details: always
  metrics:
    export:
      prometheus:
        enabled: true
```

**11.3 Create Health Indicator**

Create in each service `src/main/java/com/lab/[service]/health/KafkaHealthIndicator.java`:

```java
package com.lab.order.health;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import java.util.Properties;
import java.util.concurrent.TimeUnit;

@Component
public class KafkaHealthIndicator implements HealthIndicator {
    
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;
    
    @Override
    public Health health() {
        try {
            Properties props = new Properties();
            props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
            
            try (AdminClient adminClient = AdminClient.create(props)) {
                adminClient.listTopics().names().get(3, TimeUnit.SECONDS);
                return Health.up()
                        .withDetail("kafka", "Available")
                        .withDetail("bootstrap-servers", bootstrapServers)
                        .build();
            }
        } catch (Exception e) {
            return Health.down()
                    .withDetail("kafka", "Unavailable")
                    .withDetail("error", e.getMessage())
                    .build();
        }
    }
}
```

---

#### Step 12: Test Advanced Features

**12.1 Test Partitioning**

Create multiple orders with the same email:

```bash
for i in {1..5}; do
  curl -X POST http://localhost:8081/api/orders \
    -H "Content-Type: application/json" \
    -d "{
      \"productName\": \"Product $i\",
      \"quantity\": $i,
      \"price\": 99.99,
      \"customerEmail\": \"same-user@example.com\"
    }"
  sleep 1
done
```

Check Kafka UI (http://localhost:8080) to see messages distributed across partitions.

**12.2 Test Error Handling**

Create an order with invalid quantity:

```bash
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productName": "Invalid Product",
    "quantity": -5,
    "price": 99.99,
    "customerEmail": "error@example.com"
  }'
```

Check DLQ topic in Kafka UI for the failed message.

**12.3 Test Health Endpoints**

```bash
# Order Service
curl http://localhost:8081/actuator/health

# Inventory Service
curl http://localhost:8082/actuator/health

# Notification Service
curl http://localhost:8083/actuator/health
```

---

### Part 3 Checkpoint

You should have:
- Partitioned topics for better scalability
- Dead letter queue for failed messages
- Manual acknowledgment for better control
- Health checks for monitoring
- Kafka UI for visualization

---

## Final Testing and Validation

### Complete End-to-End Test

```bash
# 1. Ensure all infrastructure is running
docker-compose -f docker-compose-infra.yml ps

# 2. Start all services
# Terminal 1: Order Service
cd ~/kafka-microservices/order-service && mvn spring-boot:run

# Terminal 2: Inventory Service
cd ~/kafka-microservices/inventory-service && mvn spring-boot:run

# Terminal 3: Notification Service
cd ~/kafka-microservices/notification-service && mvn spring-boot:run

# 3. Create test orders
curl -X POST http://localhost:8081/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "productName": "Final Test Product",
    "quantity": 10,
    "price": 1299.99,
    "customerEmail": "final-test@example.com"
  }'

# 4. Verify in all databases
docker exec -it postgres-order psql -U postgres -d orderdb -c "SELECT * FROM orders ORDER BY id DESC LIMIT 1;"

docker exec -it mongodb-inventory mongosh -u admin -p admin --authenticationDatabase admin --eval "use inventorydb; db.inventory.find().sort({_id:-1}).limit(1).pretty()"

docker exec -it mariadb-notification mysql -u notifuser -pnotifpass notificationdb -e "SELECT * FROM notifications ORDER BY id DESC LIMIT 1;"

# 5. Check Kafka UI
# Open http://localhost:8080 and verify messages in topics
```

---

## Troubleshooting

### Common Issues

**1. Kafka Connection Refused**
```
Error: Connection to node -1 could not be established
```
**Solution**: Ensure Kafka and Zookeeper are running:
```bash
docker ps | grep kafka
docker logs kafka
```

**2. Database Connection Failed**
```
Error: Connection refused
```
**Solution**: Check database containers:
```bash
docker ps | grep -E "postgres|mongo|mariadb"
```

**3. Consumer Not Receiving Messages**
```
No logs in consumer service
```
**Solution**: 
- Check consumer group ID is unique per service
- Verify topic name matches in producer and consumer
- Check Kafka UI for messages in topic

**4. Serialization Errors**
```
Error: Could not deserialize message
```
**Solution**: Ensure DTOs match exactly between producer and consumer

---

## Additional Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring Kafka Documentation](https://spring.io/projects/spring-kafka)
- [Event-Driven Architecture Patterns](https://martinfowler.com/articles/201701-event-driven.html)
- [Microservices Patterns](https://microservices.io/patterns/)
