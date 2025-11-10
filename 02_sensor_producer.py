from kafka import KafkaProducer
from configs import kafka_config
import json, random, time
from datetime import datetime

MY_ID = "oleksiy"
TOPIC = f"building_sensors_{MY_ID}"


SENSOR_ID = random.randint(10000, 99999)

producer = KafkaProducer(
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda v: str(v).encode("utf-8"),
)

print(f"✅ Producer started. Sensor {SENSOR_ID} → {TOPIC}")

try:
    for i in range(30):
        payload = {
            "sensor_id": SENSOR_ID,
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "temperature": round(random.uniform(25.0, 45.0), 2),
            "humidity": round(random.uniform(15.0, 85.0), 2),
        }
        producer.send(TOPIC, key=SENSOR_ID, value=payload)
        producer.flush()
        print(f"[{i:02}] sent: {payload}")
        time.sleep(random.uniform(1.0, 2.5))
except KeyboardInterrupt:
    pass
finally:
    producer.close()
    print("Producer closed.")

