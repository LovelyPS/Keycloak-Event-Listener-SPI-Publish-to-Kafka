package com.example.keycloak.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.jboss.logging.Logger;
import org.keycloak.events.Event;
import org.keycloak.events.EventListenerProvider;
import org.keycloak.events.admin.AdminEvent;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Properties;
import java.util.Map;

public class KafkaEventListenerProvider implements EventListenerProvider {

    private static final Logger log = Logger.getLogger(KafkaEventListenerProvider.class);
    private final KafkaProducer<String, String> producer;
    private final String topic;

    private static final ObjectMapper mapper = new ObjectMapper();

    public KafkaEventListenerProvider(Properties kafkaProps, String topic) {
        this.producer = new KafkaProducer<>(kafkaProps);
        this.topic = topic;
    }

    @Override
    public void onEvent(Event event) {
        try {
            // build a JSON object containing useful fields including user info
            ObjectNode node = mapper.createObjectNode();
            node.put("type", event.getType().toString());
            node.put("clientId", event.getClientId());
            node.put("userId", event.getUserId());
            node.put("realmId", event.getRealmId());
            node.put("ipAddress", event.getIpAddress());
            // details map may contain username, error, etc.
            if (event.getDetails() != null && !event.getDetails().isEmpty()) {
                ObjectNode detailsNode = mapper.createObjectNode();
                for (Map.Entry<String, String> e : event.getDetails().entrySet()) {
                    detailsNode.put(e.getKey(), e.getValue());
                }
                node.set("details", detailsNode);
            }

            String payload = mapper.writeValueAsString(node);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, event.getType().toString(), payload);
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to send event to Kafka", exception);
                }
            });
        } catch (Exception e) {
            log.error("Exception while forwarding Keycloak event to Kafka", e);
        }
    }

    @Override
    public void close() {
        producer.close();
    }

    @Override
    public void onEvent(AdminEvent adminEvent, boolean includeRepresentation) {
        try {
            ObjectNode node = mapper.createObjectNode();
            node.put("resourcePath", adminEvent.getResourcePath());
            node.put("operationType", adminEvent.getOperationType().toString());
            node.put("realmId", adminEvent.getRealmId());
            node.put("resourceType", adminEvent.getResourceType() != null ? adminEvent.getResourceType().toString() : null);
            if (includeRepresentation && adminEvent.getRepresentation() != null) {
                node.put("representation", adminEvent.getRepresentation());
            }
            String payload = mapper.writeValueAsString(node);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, "ADMIN_EVENT", payload);
            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    log.error("Failed to send admin event to Kafka", exception);
                }
            });
        } catch (Exception e) {
            log.error("Exception while forwarding Keycloak admin event to Kafka", e);
        }
    }
}