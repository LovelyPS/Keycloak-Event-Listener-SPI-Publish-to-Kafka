# Keycloak Kafka Event Listener SPI

This workspace contains a sample implementation of a **Keycloak Event Listener SPI** that forwards every event occurring in Keycloak to an Apache Kafka topic. It includes:

- A Maven module (`keycloak-kafka-listener`) implementing the SPI
- A Python consumer script (`kafka_consumer.py`) for testing
- A `docker-compose.yaml` to spin up a local Kafka broker (with Zookeeper)
- Instructions for building, deploying, and exercising the system

---

## Architecture Overview 📦

```
Keycloak (custom provider)  ->  Kafka broker  ->  Consumer (Python script)
      |                              ^
      |                              |
   User/Admin events               Docker
```

1. **Custom SPI**: A Java module implementing `EventListenerProvider` and `EventListenerProviderFactory`. When Keycloak generates an event (login, logout, user creation, admin changes, etc.) the provider serializes the event as JSON and sends it to a Kafka topic using the Kafka Java client.

2. **Kafka broker**: Receives events on a topic (default `keycloak-events`). You can run Kafka anywhere reachable by Keycloak; the example uses Docker for convenience.

3. **Consumer**: A simple Python script connects to Kafka and prints received events. Useful for verifying that the pipeline works and for building downstream logic.

---

## Prerequisites ✅

- Java 17+ and Maven (for building the SPI)
- Docker & Docker Compose (to run Kafka/Zookeeper)
- Python 3.7+ and `pip` (for the consumer)
- A Keycloak installation (can also run in Docker)

Note: you don't need a separate Kafka installation if you use the provided Docker Compose file.

---

## 1. Build the SPI module 🛠

1. Open a terminal and go to the Java project:

   ```powershell
   cd C:\Users\123lo\OneDrive\Desktop\Lovely\Projects\GenAI_Projects\Kecloak_EventListener_SPI\keycloak-kafka-listener
   ```

2. Build the shaded JAR:

   ```powershell
   mvn clean package
   # or, if you have the wrapper: mvnw.cmd clean package
   ```

   After a successful build the resulting fat JAR will appear in `target/`:
   `keycloak-kafka-listener-1.0.0-shaded.jar` (bundles Kafka client, Jackson, etc.)

---

## 2. Deploy JAR to Keycloak 🚀

Copy the shaded JAR into the `providers/` directory of your Keycloak installation.

- **If running Keycloak locally**:
  ```powershell
  copy target\keycloak-kafka-listener-1.0.0-shaded.jar C:\path\to\keycloak\providers\
  ```

- **If running Keycloak in Docker** (example):
  ```powershell
  docker run -p 8080:8080 `
    -e KC_BOOTSTRAP_ADMIN_USERNAME=admin `
    -e KC_BOOTSTRAP_ADMIN_PASSWORD=admin `
    -v "C:\...\keycloak-kafka-listener\target:/opt/keycloak/providers" `
    quay.io/keycloak/keycloak:latest start-dev
  ```

---

## 3. Start Kafka (Docker Compose) 🐳

From the workspace root run:

```powershell
cd C:\Users\123lo\OneDrive\Desktop\Lovely\Projects\GenAI_Projects\Kecloak_EventListener_SPI
docker-compose pull      # download broker images
docker-compose up -d      # start Kafka+Zookeeper
```

Stop the stack with `docker-compose down`.

> The broker listens on `localhost:9092` and Zookeeper on `2181`.

---

## 4. Configure Keycloak to use the SPI ⚙️

1. **Bootstrap properties**

   When starting Keycloak, provide the Kafka bootstrap servers and optionally topic:

   ```powershell
   # environment variable version
   -e KEYCLOAK_KAFKA_BOOTSTRAP_SERVERS=host.docker.internal:9092
   -e KEYCLOAK_KAFKA_TOPIC=keycloak-events
   ```

   or, if using command-line system properties:

   ```powershell
   -Dkeycloak.kafka.bootstrap.servers=host.docker.internal:9092 \
   -Dkeycloak.kafka.topic=keycloak-events
   ```

   Use `host.docker.internal` when Keycloak runs in Docker and Kafka on the host.

2. **Enable the event listener**

   - Log in to the admin console (`http://localhost:8080/auth/`)
   - Go to **Realm Settings → Events → Event Listeners**
   - Add `kafka` to the list and save

3. Restart Keycloak (if it was already running) so the configuration is picked up.

Look for this log line indicating initialization:

```
Kafka Event Listener initialized with bootstrap servers: <address>, topic: <topic>
```

---

## 5. Run the Python consumer 🐍

Install dependencies and run the consumer script:

```powershell
cd C:\Users\123lo\OneDrive\Desktop\Lovely\Projects\GenAI_Projects\Kecloak_EventListener_SPI
pip install -r requirements.txt
python kafka_consumer.py --bootstrap-servers localhost:9092 --from-beginning
```

The consumer prints each message received on the configured topic, including JSON payloads with `userId`, `username`, etc.

---

## 6. Trigger and observe events 🔍

- Perform actions in Keycloak (login, logout, create/update/delete user, admin operations).
- Produced events appear both in the Keycloak log and in the consumer output.

Example consumer output after serialization changes:

```
[<timestamp>] Event Type: LOGIN
Partition: 0 | Offset: 5
Payload:
{"type":"LOGIN","clientId":"account","userId":"7e...","realmId":"master","ipAddress":"127.0.0.1","details":{"username":"admin"}}
--------------------------------------------------------------------------------
```

You can extract `userId` or details for auditing, monitoring, or downstream processing.

---

## 7. Extending the SPI

- Modify `KafkaEventListenerProvider.java` to add fields, transform events, or send only selected types.
- Update `pom.xml` to include extra libraries if needed (e.g. Avro, Protobuf,
  custom metrics).
- Rebuild and redeploy whenever you change the code.

---

## 8. Troubleshooting 🛠

- **No broker available**: ensure Kafka container is running and `bootstrap.servers` address
  is reachable from Keycloak (use `host.docker.internal` inside containers).
- **Producer warnings**: restart Keycloak after Kafka becomes available.
- **Python consumer errors**: verify `requirements.txt` installed, correct host/port, topic name.
- **JAR loading warnings**: remove duplicate jars (`original-*.jar`) from the providers folder
  or rebuild with a clean `mvn clean package`.

---

## Notes & Best Practices

- In production, run Kafka and Keycloak on separate machines or containers with proper
  networking and authentication (SASL/SSL). The sample here is for development only.
- The SPI listens to both `Event` and `AdminEvent`; you may want to filter
  sensitive details before sending to Kafka.
- Consider using schemas (Avro, JSON Schema) for payload structure and
  implement retry/batching in the producer if high throughput is required.

---

Feel free to modify, extend, or integrate this architecture into your own environment!
