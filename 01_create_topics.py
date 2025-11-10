from kafka.admin import KafkaAdminClient, NewTopic
from configs import kafka_config
import time
import sys

from kafka.admin import KafkaAdminClient, NewTopic
from configs import kafka_config
import sys
import time

# --- Налаштування ---
MY_ID = "oleksiy"
TOPICS = {
    'building_sensors': 2,
    'temperature_alerts': 1,
    'humidity_alerts': 1,
    'iot_alerts': 1  # <--- Фінальний топік
}
REPLICATION_FACTOR = 1
CLIENT_ID = f"admin_{MY_ID}"


def make_admin():
    return KafkaAdminClient(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
        client_id=CLIENT_ID
    )


try:
    # 1. Створення AdminClient
    admin = make_admin()
except Exception as e:
    print(f"❌ NoBrokersAvailable / auth error: {e}")
    sys.exit(1)

# 2. Формування списку нових топіків
new_topics = [
    NewTopic(name=f'{name}_{MY_ID}', num_partitions=parts, replication_factor=REPLICATION_FACTOR)
    for name, parts in TOPICS.items()
]

# 3. Блок для створення топіків
try:
    # --- КЛЮЧОВИЙ РЯДОК, ЯКОГО БРАКУВАЛО ---
    admin.create_topics(new_topics=new_topics, validate_only=False)
    time.sleep(1)  # Даємо час Kafka на реєстрацію
    print("\n✅ Усі 4 топіки успішно створені або вже існували.")

except Exception as e:
    if 'TopicAlreadyExistsError' in str(e):
        print("\n⚠️ Топіки вже існують. Продовжуємо роботу.")
    else:
        print(f"\n❌ Помилка при створенні топіків: {e}")

finally:
    # 4. Перевіряємо список існуючих топіків
    try:
        topic_list = admin.list_topics()
        print("\n--- Список топіків із вашим ID ---")

        # Використовуємо надійну ітерацію по топіках
        if hasattr(topic_list, 'keys'):
            topic_names = topic_list.keys()
        else:
            topic_names = topic_list

        # Виводимо тільки ті, що містять ваш ID
        [print(topic) for topic in topic_names if MY_ID in topic]

    except Exception as e:
        print(f"❌ Помилка при виведенні списку топіків: {e}")

    admin.close()