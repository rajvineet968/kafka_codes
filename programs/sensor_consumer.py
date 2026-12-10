
from confluent_kafka import Consumer
import json

THRESHOLD = 30

# Kafka configuration
config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'sensor-group',
    'auto.offset.reset': 'earliest'
}

# Create consumer
consumer = Consumer(config)

# Subscribe to topic
consumer.subscribe(['sensor.topic'])

print("Waiting for sensor data...")

while True:
    msg = consumer.poll(1.0)

    if msg is None:
        continue

    if msg.error():
        print("Error:", msg.error())
        continue

    # Convert JSON into Python dictionary
    data = json.loads(msg.value().decode('utf-8'))

    print("Sensor ID:", data['sensor_id'])
    print("Temperature:", data['temperature'])
    print("Humidity:", data['humidity'])

    if data["temperature"] > THRESHOLD:
        print("ALERT! High temperature:", data["temperature"])

    print("-------------------------")

consumer.close()
