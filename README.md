# Real-Time Retail Streaming Lakehouse Pipeline using Kafka and Microsoft Fabric

## Overview

This project demonstrates an enterprise-grade real-time retail analytics pipeline built using Apache Kafka, PostgreSQL, PySpark, and Microsoft Fabric following Medallion Architecture principles.

The solution was designed to address challenges commonly faced by retail organizations where transactional sales systems generate continuous high-volume events, but business analytics systems struggle with scalability, delayed reporting, and operational database overload.

The architecture enables near real-time ingestion, scalable processing, replay capability, fault tolerance, and analytical readiness using a modern lakehouse approach.

---

# Business Problem Statement

Traditional retail reporting systems often rely on scheduled batch ETL jobs that process transactional data at fixed intervals. This introduces several business challenges:

* Delayed sales visibility for business stakeholders
* Increased load on OLTP databases from analytical queries
* Lack of real-time operational insights
* Difficulty handling replay and recovery during failures
* Limited scalability for growing transaction volumes
* Inability to support near real-time analytics use cases

This project solves these problems by implementing an event-driven streaming architecture where retail transactions are continuously ingested, processed, and stored in a scalable lakehouse environment.

---

# Solution Architecture

PostgreSQL
     ↓
Kafka Producer
     ↓
Apache Kafka Topic
     ↓
Kafka Consumer
     ↓
Bronze Layer (Raw Parquet Storage)
     ↓
Microsoft Fabric Lakehouse
     ↓
Silver Layer (Cleaned & Deduplicated Data)
     ↓
Gold Layer (Business KPIs & Analytics)


---

# Key Engineering Concepts Implemented

## 1. Event-Driven Streaming Architecture

Implemented a distributed streaming pipeline using Apache Kafka to decouple transactional systems from analytical systems and enable scalable event ingestion.

---

## 2. Medallion Architecture

### Bronze Layer

* Stores immutable raw streaming events
* Supports replayability and auditing
* Preserves historical event integrity

### Silver Layer

* Applies schema validation
* Performs data cleansing
* Removes duplicate transactions
* Creates trusted analytical datasets

### Gold Layer

* Generates business-ready KPIs
* Supports dashboards and reporting
* Enables analytical consumption

---

## 3. Kafka Reliability & Durability

Implemented enterprise-grade Kafka producer and consumer configurations:

### Producer Features

* Idempotent producer
* Retry handling
* Compression optimization
* Batch optimization
* Acknowledgment guarantees

### Consumer Features

* Controlled offset management
* Replay-safe processing
* Micro-batching
* Time-window flushing
* At-least-once processing semantics

---

## 4. Historical Replay Capability

Designed replay and backfill support to allow complete historical rebuilding of the Bronze layer from PostgreSQL source systems.

This supports:

* Disaster recovery
* Pipeline rebuilding
* Historical reprocessing
* Audit reconstruction

---

## 5. Partitioned Lakehouse Storage

Implemented partitioned parquet storage strategy using:

year/month/day/hour

This improves:

* Query performance
* Partition pruning
* Scalability
* Analytical efficiency

---

# Technologies Used

| Technology          | Purpose                              |
| ------------------- | ------------------------------------ |
| PostgreSQL          | Source transactional database        |
| Apache Kafka        | Distributed streaming platform       |
| Python              | Producer and consumer implementation |
| PySpark             | Distributed data transformation      |
| Microsoft Fabric    | Lakehouse platform                   |
| OneLake             | Centralized data lake storage        |
| Parquet             | Columnar analytical storage          |
| Delta Lake Concepts | Medallion architecture patterns      |

---

# Microsoft Fabric Components Used

* Fabric Lakehouse
* OneLake Storage
* PySpark Notebooks
* Spark Engine
* Medallion Architecture
* Lakehouse Files Storage

---

# Data Engineering Challenges Solved

## 1. Duplicate Event Handling

The pipeline intentionally follows at-least-once processing semantics to prioritize durability over data loss.

Duplicate handling was implemented downstream in the Silver layer using transaction-level deduplication logic.

---

## 2. Replay & Recovery

Implemented Kafka offset reset and replay logic to support full historical reconstruction of streaming datasets.

---

## 3. Streaming Durability

Kafka offset commits were delayed until successful Bronze persistence to avoid silent data loss during failures.

---

## 4. Micro-Batch Optimization

Implemented configurable:

* batch-size triggers
* time-window flush triggers

to balance:

* latency
* small-file optimization
* streaming throughput

---

# Enterprise Design Considerations

The solution was designed keeping enterprise scalability and operational patterns in mind:

* Separation of ingestion and analytical layers
* Replayable event architecture
* Fault-tolerant streaming design
* Schema enforcement strategy
* Scalable partitioning approach
* Operational observability through structured logging
* Secure environment configuration using `.env`
* GitHub-ready project structure

---

# Future Enhancements

Potential enterprise upgrades include:

* Delta Lake implementation
* Fabric Pipeline orchestration
* Eventstream integration
* Real-time dashboarding
* Data quality quarantine framework
* Kafka DLQ implementation
* Schema Registry integration
* CI/CD deployment automation
* Monitoring & alerting framework

---

