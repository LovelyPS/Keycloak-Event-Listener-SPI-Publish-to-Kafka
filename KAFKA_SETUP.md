# Keycloak Kafka Events - Python Consumer

A simple Python script to consume Keycloak events from Kafka.

## Setup

### Prerequisites

- Python 3.7+
- pip (Python package manager)

### Installation

1. Navigate to the project root:
   ```powershell
   cd C:\Users\123lo\OneDrive\Desktop\Lovely\Projects\GenAI_Projects\Kecloak_EventListener_SPI
   ```

2. Install dependencies:
   ```powershell
   pip install -r requirements.txt
   ```

## Usage

### Basic Usage (connect to localhost:9092, topic: keycloak-events)

```powershell
python kafka_consumer.py
```

### Custom Bootstrap Servers

```powershell
python kafka_consumer.py --bootstrap-servers your-kafka-host:9092
```

### Start from Beginning

Read all messages from the start of the topic:

```powershell
python kafka_consumer.py --from-beginning
```

### Custom Topic and Group

```powershell
python kafka_consumer.py --topic my-events --group-id my-consumer-group
```

### Combine Options

```powershell
python kafka_consumer.py --bootstrap-servers kafka-server:9092 --topic keycloak-events --from-beginning --group-id keycloak-listener
```

## Expected Output

When Keycloak events are published, you'll see:

```
[<timestamp>] Event Type: USER_LOGIN
Partition: 0 | Offset: 1234
Payload:
<event details>
--------------------------------------------------------------------------------
```

## Troubleshooting

**Connection refused?**
- Ensure Kafka broker is running on the specified host:port
- Check firewall/network access from your machine to Kafka

**No messages appearing?**
- Confirm the topic name matches Keycloak's configured topic (`keycloak-events` by default)
- Verify events are being triggered in Keycloak (user login, admin actions, etc.)
- Check Keycloak logs for "Kafka Event Listener initialized" message

**Stop the consumer**
- Press `Ctrl+C` in the terminal

## Architecture

The consumer connects to a Kafka broker and subscribes to the configured topic. It reads messages as they arrive (or from the beginning if `--from-beginning` is used) and displays them with metadata (timestamp, partition, offset).

The Keycloak SPI (Java module) publishes events as they occur in the Keycloak realm.

---

## Running a Local Kafka Broker

If you don't already have Kafka running, the easiest way is to use Docker.
From the project root you can start a lightweight broker+Zookeeper with:

```bash
# start zookeeper + kafka containers (must have Docker installed)
docker-compose up -d
```

This YAML defines:

```yaml
services:
  zookeeper:
    image: wurstmeister/zookeeper:3.4.6
    ports:
      - "2181:2181"
  kafka:
    image: wurstmeister/kafka:2.12-2.5.0
    ports:
      - "9092:9092"
    environment:
      KAFKA_ZOOKEEPER_CONNECT: "zookeeper:2181"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://localhost:9092"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    depends_on:
      - zookeeper
```

After the containers are running you can verify with:

```bash
docker-compose ps
# or
netstat -ano | findstr 9092
```

Your consumer script and Keycloak should now be able to connect to `localhost:9092`.

To stop the stack:

```bash
docker-compose down
```

