
from confluent_kafka import Producer
import json

producer = Producer({
    'bootstrap.servers': 'localhost:9092'
})

THRESHOLD = 30

sensor_data = [
    {"sensor_id": 1, "temperature": 25.5, "humidity": 60},
    {"sensor_id": 2, "temperature": 28.0, "humidity": 55},
    {"sensor_id": 3, "temperature": 35.5, "humidity": 70},
    {"sensor_id": 4, "temperature": 32.0, "humidity": 65}
]

for reading in sensor_data:

    message = json.dumps(reading)

    producer.produce(
        topic='sensor.topic',
        value=message
    )

    print("Published:", message)

    if reading["temperature"] > THRESHOLD:
        print("ALERT! High temperature:", reading["temperature"])

producer.flush()

print("All messages published!")
