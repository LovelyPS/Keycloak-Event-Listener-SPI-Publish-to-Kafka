#!/usr/bin/env python3
"""
Kafka Consumer for Keycloak Events
Receives and displays events published by the Keycloak SPI.
"""

import sys
import json
import argparse
from kafka import KafkaConsumer
from kafka.errors import KafkaError


def main():
    parser = argparse.ArgumentParser(
        description="Consume Keycloak events from Kafka topic"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default="localhost:9092",
        help="Kafka bootstrap servers (default: localhost:9092)",
    )
    parser.add_argument(
        "--topic",
        default="keycloak-events",
        help="Kafka topic to consume from (default: keycloak-events)",
    )
    parser.add_argument(
        "--from-beginning",
        action="store_true",
        help="Read messages from the beginning of the topic",
    )
    parser.add_argument(
        "--group-id",
        default="keycloak-event-listener",
        help="Consumer group ID (default: keycloak-event-listener)",
    )

    args = parser.parse_args()

    print(f"Connecting to Kafka broker at: {args.bootstrap_servers}")
    print(f"Topic: {args.topic}")
    print(f"Consumer Group: {args.group_id}")
    print("-" * 80)

    try:
        # Create Kafka consumer
        consumer = KafkaConsumer(
            args.topic,
            bootstrap_servers=args.bootstrap_servers.split(","),
            group_id=args.group_id,
            auto_offset_reset="earliest" if args.from_beginning else "latest",
            value_deserializer=lambda m: m.decode("utf-8") if m else None,
            key_deserializer=lambda m: m.decode("utf-8") if m else None,
            session_timeout_ms=10000,
            reconnect_backoff_ms=1000,
        )

        print(f"✓ Connected! Waiting for Keycloak events...\n")

        # Consume messages
        for message in consumer:
            print(f"[{message.timestamp}] Event Type: {message.key}")
            print(f"Partition: {message.partition} | Offset: {message.offset}")
            print(f"Payload:\n{message.value}")
            print("-" * 80)

    except KafkaError as e:
        print(f"✗ Kafka Error: {e}", file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n✓ Consumer stopped by user.")
        sys.exit(0)
    except Exception as e:
        print(f"✗ Error: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
