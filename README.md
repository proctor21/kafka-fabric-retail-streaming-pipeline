# Retail Real-Time Streaming Analytics POC

## Overview

This project demonstrates a real-time retail streaming data engineering pipeline using:

- PostgreSQL
- Apache Kafka
- Python Producer/Consumer
- Microsoft Fabric
- Medallion Architecture

The POC simulates GAP-style US retail transactional streaming architecture.

---

# Final Architecture

PostgreSQL Retail DB
        ↓
Kafka Producer
        ↓
Kafka Topic (orders-topic)
        ↓
Kafka Consumer
        ↓
Validation + Alerts + DLQ
        ↓
Microsoft Fabric Eventstream
        ↓
Bronze Layer
        ↓
Silver Layer
        ↓
Gold Layer (Curated Business KPIs)

---

# Components

## PostgreSQL

Acts as OLTP transactional retail database.

Contains:
- retail_sales table
- GAP-style retail transactions
- US retail stores
- omni-channel sales data
- payment methods
- customer segments

---

## Kafka Producer

Reads retail transactions from PostgreSQL and streams them into Kafka topic.

### Features

- Retry Policy
- Ordering Mechanism
- Compression
- Idempotence
- Logging
- Real-Time Event Simulation

---

## Kafka Consumer

Consumes retail events from Kafka.

### Features

- Manual Offset Commit
- Validation Logic
- High Value Transaction Alerts
- Dead Letter Queue (DLQ)
- Real-Time Processing
- Logging and Metrics

---

## Dead Letter Queue (DLQ)

Failed events are redirected to:

orders-dlq

### Examples

- Invalid payment type
- Corrupted event payload
- Invalid quantity
- Invalid transaction amount

---

# Kafka Topics

| Topic | Purpose |
|-------|----------|
| orders-topic | Main retail streaming topic |
| orders-dlq | Failed event storage topic |

---

# Medallion Architecture

## Bronze Layer

Stores raw Kafka retail events.

### Example
- Raw JSON retail transactions
- Unprocessed streaming data

---

## Silver Layer

Stores cleaned and transformed retail data.

### Transformations
- Schema standardization
- Data validation
- Null handling
- Data quality checks

---

## Gold Layer

Stores business-ready curated datasets and KPIs.

### Examples
- Total Sales
- Store-wise Revenue
- Category Performance
- Payment Analytics
- Daily Transaction Metrics

---

# Technologies Used

- Python
- PostgreSQL
- Apache Kafka
- Docker
- VS Code
- Microsoft Fabric

---

# Setup Instructions

## 1. Start Kafka Infrastructure

```bash
docker compose up -d
```

---

## 2. Run Kafka Producer

```bash
python producer.py
```

---

## 3. Run Kafka Consumer

```bash
python consumer.py
```

---

# Real-Time Streaming Flow

## Producer Flow

PostgreSQL
    ↓
Kafka Producer
    ↓
orders-topic

---

## Consumer Flow

orders-topic
      ↓
Validation
      ↓
Business Processing
      ↓
DLQ Handling
      ↓
Processed Events

---

# Enterprise Features Implemented

- Real-Time Event Streaming
- Retry Policy
- Event Ordering
- DLQ Architecture
- Fault Tolerance
- Manual Offset Management
- Validation Layer
- Real-Time Alerts
- Streaming Analytics Simulation
- Retail Transaction Processing

---

# Business Use Case

This POC simulates enterprise retail streaming architecture similar to real-world retail systems used for:

- Retail transaction ingestion
- Real-time event processing
- Streaming analytics
- Retail KPI generation
- Enterprise data engineering pipelines

---

# Future Enhancements

- Microsoft Fabric Eventstream Integration
- Bronze / Silver / Gold Layer Implementation
- CDC using Debezium
- Multi-Partition Kafka Topics
- Schema Registry
- Kafka Monitoring UI
- Inventory Streaming Pipeline

---