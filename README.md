# Kafka Distributed Chat System

## Overview
This project implements a distributed chat system using Apache Kafka.
It demonstrates real-time messaging, scalability, fault tolerance, and performance monitoring.

## Architecture
- Kafka Cluster (2 brokers + ZooKeeper)
- Python Producer (message simulation)
- Java GUI Consumer (real-time visualization)
- Analytics Consumer (throughput, recovery time)
- Database Consumer (SQLite persistence)

## Features
- Real-time chat visualization
- Multiple chat rooms
- Join/Leave event tracking
- Replay history
- Fault tolerance
- Performance metrics (throughput, recovery time, offset gaps)

## How to Run

### 1. Start Kafka Cluster
docker-compose up -d

### 2. Run Producer
cd kafka-chat  
python producer.py

### 3. Run Consumers
python analytics_consumer.py  
python db_consumer.py

### 4. Start GUI
mvn exec:java "-Dexec.mainClass=com.chat.distributedchat.ChatGUI"

## Fault Tolerance Test
docker stop kafka1  
docker start kafka1  

## Kafka UI
http://localhost:8080

## Database
chat.db

## Conclusion
The system demonstrates a real distributed architecture using Kafka, with real-time processing and fault tolerance.