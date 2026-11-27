"""Крок 2. Імітація одного датчика.

Один запуск = один датчик з постійним випадковим ID. Щоб імітувати кілька
датчиків, запустіть скрипт кілька разів одночасно (в окремих терміналах).

    python sensor_producer.py                  # нескінченно, раз на 2 с
    python sensor_producer.py --interval 1 --count 20
"""

import argparse
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

from configs import HUMIDITY_RANGE, TEMPERATURE_RANGE, TOPIC_SENSORS, kafka_config


def parse_args():
    parser = argparse.ArgumentParser(description="Building sensor simulator")
    parser.add_argument("--interval", type=float, default=2.0, help="секунд між вимірюваннями")
    parser.add_argument("--count", type=int, default=0, help="кількість повідомлень (0 = без обмеження)")
    return parser.parse_args()


def main():
    args = parse_args()
    sensor_id = random.randint(1000, 9999)

    producer = KafkaProducer(**kafka_config())

    print(f"Sensor {sensor_id} started -> topic '{TOPIC_SENSORS}'")
    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            data = {
                "sensor_id": sensor_id,
                "timestamp": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "temperature": round(random.uniform(*TEMPERATURE_RANGE), 2),
                "humidity": round(random.uniform(*HUMIDITY_RANGE), 2),
            }
            producer.send(
                TOPIC_SENSORS,
                key=str(sensor_id).encode("utf-8"),
                value=json.dumps(data).encode("utf-8"),
            )
            producer.flush()
            sent += 1
            print(f"[{sent}] sent: {data}")
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.close()
        print(f"Sensor {sensor_id}: {sent} messages sent.")


if __name__ == "__main__":
    main()
