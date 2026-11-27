"""Спільні налаштування: підключення до Kafka, імена топіків, порогові значення.

Підключення можна змінити через змінні оточення, не редагуючи код:
    KAFKA_BOOTSTRAP_SERVERS   (за замовчуванням localhost:9092)
    KAFKA_USERNAME / KAFKA_PASSWORD   якщо задані, вмикається SASL_PLAINTEXT + PLAIN
"""

import os

MY_NAME = "dmytro_sherstobitov"

TOPIC_SENSORS = f"{MY_NAME}_building_sensors"
TOPIC_TEMPERATURE_ALERTS = f"{MY_NAME}_temperature_alerts"
TOPIC_HUMIDITY_ALERTS = f"{MY_NAME}_humidity_alerts"
ALL_TOPICS = [TOPIC_SENSORS, TOPIC_TEMPERATURE_ALERTS, TOPIC_HUMIDITY_ALERTS]

# Діапазони генерації даних датчиком
TEMPERATURE_RANGE = (25, 45)
HUMIDITY_RANGE = (15, 85)

# Порогові значення для сповіщень
TEMPERATURE_MAX = 40
HUMIDITY_MAX = 80
HUMIDITY_MIN = 20


def kafka_config():
    """Параметри підключення, спільні для producer, consumer та admin client."""
    config = {
        "bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(","),
    }
    username = os.getenv("KAFKA_USERNAME")
    if username:
        config.update(
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="PLAIN",
            sasl_plain_username=username,
            sasl_plain_password=os.getenv("KAFKA_PASSWORD", ""),
        )
    return config
