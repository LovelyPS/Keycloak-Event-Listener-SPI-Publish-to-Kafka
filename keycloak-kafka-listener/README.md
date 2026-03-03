# Keycloak Kafka Event Listener SPI

This sample project demonstrates how to create a custom Keycloak Event Listener SPI that forwards Keycloak events to an Apache Kafka topic. It produces a fat (uber) JAR suitable for deployment to a Keycloak server.

## Project Structure

```
keycloak-kafka-listener/
├── pom.xml
└── src
    ├── main
    │   ├── java/com/example/keycloak/kafka/
    │   │   ├── KafkaEventListenerProvider.java
    │   │   └── KafkaEventListenerProviderFactory.java
    │   └── resources/META-INF/services/
    │       └── org.keycloak.events.EventListenerProviderFactory
    └── test (optional)
```

## Build

Install Maven and run:
```bash
mvn clean package
```
The resulting JAR will be located in `target/keycloak-kafka-listener-1.0.0.jar`.

## Configuration and Deployment

1. Copy the JAR to your Keycloak instance:
   ```bash
   cp target/keycloak-kafka-listener-1.0.0.jar $KEYCLOAK_HOME/providers/
   ```
2. Configure the Kafka settings for the provider. You can use the `standalone.xml` or `standalone-ha.xml` configuration file under the `<subsystem xmlns="urn:jboss:domain:keycloak-server:1.1">` section, or set system properties:
   ```xml
   <spi name="eventsListener">
     <provider name="kafka" enabled="true">
       <properties>
         <property name="bootstrap.servers">kafka:9092</property>
         <property name="topic">keycloak-events</property>
       </properties>
     </provider>
   </spi>
   ```
3. Restart Keycloak.
4. In the admin console, go to Realm Settings → Events → Events Listeners and add `kafka` to the list.

## Notes

* The provider reads `bootstrap.servers` and optional `topic` from its configuration.
* Payloads are currently `event.toString()`; adapt to JSON or custom format as needed.
* Make sure the Kafka broker is reachable from the Keycloak server network.

## Development

- Use JDK 17 (or matching your Keycloak distribution).
- Adjust `keycloak.version` in `pom.xml` to match your Keycloak installation.

---

Feel free to extend with more sophisticated serialization, error handling, or caching.
