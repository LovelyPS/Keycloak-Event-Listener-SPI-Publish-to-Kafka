package com.example.keycloak.kafka;

import org.keycloak.Config;
import org.keycloak.events.EventListenerProvider;
import org.keycloak.events.EventListenerProviderFactory;
import org.keycloak.models.KeycloakSession;
import org.keycloak.models.KeycloakSessionFactory;
import org.jboss.logging.Logger;

import java.util.Properties;

public class KafkaEventListenerProviderFactory implements EventListenerProviderFactory {

    private static final Logger log = Logger.getLogger(KafkaEventListenerProviderFactory.class);
    public static final String PROVIDER_ID = "kafka";
    private Properties kafkaProps;
    private String topic;

    @Override
    public EventListenerProvider create(KeycloakSession session) {
        return new KafkaEventListenerProvider(kafkaProps, topic);
    }

        @Override
        public void init(Config.Scope config) {
        // Read configuration from system properties or environment variables
        String bootstrap = System.getProperty("keycloak.kafka.bootstrap.servers",
                System.getenv("KEYCLOAK_KAFKA_BOOTSTRAP_SERVERS"));
        topic = System.getProperty("keycloak.kafka.topic",
                System.getenv("KEYCLOAK_KAFKA_TOPIC"));
        
        if (bootstrap == null || bootstrap.isEmpty()) {
            log.warn("Kafka bootstrap.servers not configured. Using default: localhost:9092");
            bootstrap = "localhost:9092";
        }
        if (topic == null || topic.isEmpty()) {
            topic = "keycloak-events";
        }
        
        kafkaProps = new Properties();
        kafkaProps.put("bootstrap.servers", bootstrap);
        kafkaProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        kafkaProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        
        log.info("Kafka Event Listener initialized with bootstrap servers: " + bootstrap + ", topic: " + topic);
    }

    @Override
    public void postInit(KeycloakSessionFactory factory) {
        // no-op
    }

    @Override
    public void close() {
        // no-op
    }

    @Override
    public String getId() {
        return PROVIDER_ID;
    }

}