"""Крок 5. Читання сповіщень з temperature_alerts та humidity_alerts і виведення на екран."""

import json

from kafka import KafkaConsumer

from configs import MY_NAME, TOPIC_HUMIDITY_ALERTS, TOPIC_TEMPERATURE_ALERTS, kafka_config

LABELS = {
    TOPIC_TEMPERATURE_ALERTS: "TEMPERATURE",
    TOPIC_HUMIDITY_ALERTS: "HUMIDITY",
}


def main():
    consumer = KafkaConsumer(
        TOPIC_TEMPERATURE_ALERTS,
        TOPIC_HUMIDITY_ALERTS,
        **kafka_config(),
        group_id=f"{MY_NAME}_alerts_consumer",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )

    print(f"Subscribed to '{TOPIC_TEMPERATURE_ALERTS}' and '{TOPIC_HUMIDITY_ALERTS}'...")
    try:
        for message in consumer:
            alert = json.loads(message.value.decode("utf-8"))
            print(
                f"[{LABELS[message.topic]:11}] sensor={alert['sensor_id']} at {alert['timestamp']} "
                f"(t={alert['temperature']}°C, h={alert['humidity']}%): {alert['message']}"
            )
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
