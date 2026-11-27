# goit-de-hw-05

Домашнє завдання 5. Apache Kafka: IoT-моніторинг датчиків у будівлях.

## Запуск

```bash
pip install -r requirements.txt
```

Перевірено на локальному Kafka 4.4.0 (KRaft, Homebrew) з `kafka-python` 3.0.13 і Python 3.12:

```bash
brew install kafka
brew services start kafka      # брокер на localhost:9092
```

За замовчуванням скрипти підключаються до `localhost:9092`. Інший кластер задається змінними оточення:

```bash
export KAFKA_BOOTSTRAP_SERVERS=host:9092
export KAFKA_USERNAME=...      # якщо задано, вмикається SASL_PLAINTEXT + PLAIN
export KAFKA_PASSWORD=...
```

Порядок запуску (кожен довготривалий скрипт в окремому терміналі):

```bash
python create_topics.py        # 1. створення топіків
python alerts_processor.py     # 3-4. фільтрація та відправка сповіщень
python alerts_consumer.py      # 5. виведення сповіщень
python sensor_producer.py      # 2. датчик №1
python sensor_producer.py      # 2. датчик №2 (одночасно з першим)
```

Зупинка: `Ctrl+C`. Тоді consumer коректно виходить зі своєї групи. Якщо ж процес убито іншим способом
(закрито термінал, `kill`), брокер ще до ~45 с вважатиме його учасником групи, і новий запуск у цей час
не отримає частину партицій. Для датчика можна задати `--interval` (секунд між вимірюваннями, 2 за замовчуванням) і `--count` (кількість повідомлень, 0 = без обмеження).

## Структура

| Файл | Що робить |
|---|---|
| [configs.py](configs.py) | Підключення до Kafka, імена топіків, діапазони та пороги |
| [create_topics.py](create_topics.py) | Створює 3 топіки й виводить їх списком |
| [sensor_producer.py](sensor_producer.py) | Один запуск = один датчик із постійним випадковим ID |
| [alerts_processor.py](alerts_processor.py) | Читає `building_sensors`, фільтрує, пише в `temperature_alerts` / `humidity_alerts` |
| [alerts_consumer.py](alerts_consumer.py) | Читає обидва топіки сповіщень і виводить їх на екран |

Топіки мають префікс `dmytro_sherstobitov_`:

- `dmytro_sherstobitov_building_sensors`: усі вимірювання датчиків;
- `dmytro_sherstobitov_temperature_alerts`: температура > 40 °C;
- `dmytro_sherstobitov_humidity_alerts`: вологість > 80 % або < 20 %.

Повідомлення датчика (ключ: `sensor_id`):

```json
{"sensor_id": 4821, "timestamp": "2026-11-26T18:40:12+00:00", "temperature": 41.37, "humidity": 18.05}
```

Датчик генерує температуру в діапазоні 25–45 і вологість у діапазоні 15–85.
Сповіщення містить ті самі поля плюс `message` з описом перевищення порогу.
Одне вимірювання може дати два сповіщення: по одному в кожен топік.

## Скриншоти

### 1. Три топіки

`[print(topic) for topic in admin_client.list_topics() if "dmytro_sherstobitov" in topic]`

![Topics](screenshots/1_topics.png)

### 2. Генерація даних двома одночасними запусками датчика

![Sensors](screenshots/2_sensors.png)

### 3. Отримання даних з building_sensors і фільтрація

![Processing](screenshots/3_processing.png)

### 4. Відфільтровані дані надіслано у temperature_alerts та humidity_alerts

Вміст топіків сповіщень, прочитаний безпосередньо через Kafka CLI: 8 температурних і 4 сповіщення
про вологість. Це рівно ті повідомлення, які обробник на скриншоті 3 позначив як `-> sent to ...`.

![Alerts sent](screenshots/4_alerts_sent.png)

### 5. Отримання та виведення сповіщень

![Alerts received](screenshots/5_alerts_received.png)
