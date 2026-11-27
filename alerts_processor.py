"""Кроки 3-4. Читання building_sensors, фільтрація та відправка сповіщень.

- температура > 40 °C            -> temperature_alerts
- вологість > 80 % або < 20 %    -> humidity_alerts
"""

import json

from kafka import KafkaConsumer, KafkaProducer

from configs import (
    HUMIDITY_MAX,
    HUMIDITY_MIN,
    MY_NAME,
    TEMPERATURE_MAX,
    TOPIC_HUMIDITY_ALERTS,
    TOPIC_SENSORS,
    TOPIC_TEMPERATURE_ALERTS,
    kafka_config,
)


def build_alerts(data):
    """Повертає список пар (топік, сповіщення) для одного вимірювання."""
    alerts = []
    base = {
        "sensor_id": data["sensor_id"],
        "timestamp": data["timestamp"],
        "temperature": data["temperature"],
        "humidity": data["humidity"],
    }

    if data["temperature"] > TEMPERATURE_MAX:
        alerts.append((TOPIC_TEMPERATURE_ALERTS, {
            **base,
            "message": f"Temperature {data['temperature']}°C exceeds threshold {TEMPERATURE_MAX}°C",
        }))

    if data["humidity"] > HUMIDITY_MAX:
        alerts.append((TOPIC_HUMIDITY_ALERTS, {
            **base,
            "message": f"Humidity {data['humidity']}% exceeds threshold {HUMIDITY_MAX}%",
        }))
    elif data["humidity"] < HUMIDITY_MIN:
        alerts.append((TOPIC_HUMIDITY_ALERTS, {
            **base,
            "message": f"Humidity {data['humidity']}% is below threshold {HUMIDITY_MIN}%",
        }))

    return alerts


def main():
    consumer = KafkaConsumer(
        TOPIC_SENSORS,
        **kafka_config(),
        group_id=f"{MY_NAME}_alerts_processor",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
    )
    producer = KafkaProducer(**kafka_config())

    print(f"Listening on '{TOPIC_SENSORS}'...")
    try:
        for message in consumer:
            data = json.loads(message.value.decode("utf-8"))
            alerts = build_alerts(data)
            status = "ALERT" if alerts else "ok"
            print(
                f"received [{status:5}] sensor={data['sensor_id']} "
                f"t={data['temperature']:6.2f}°C h={data['humidity']:6.2f}% at {data['timestamp']}"
            )
            for topic, alert in alerts:
                producer.send(
                    topic,
                    key=str(alert["sensor_id"]).encode("utf-8"),
                    value=json.dumps(alert, ensure_ascii=False).encode("utf-8"),
                )
                print(f"    -> sent to '{topic}': {alert['message']}")
            if alerts:
                producer.flush()
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
