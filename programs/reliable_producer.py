
from confluent_kafka import Producer

config = {
    'bootstrap.servers': 'localhost:9092',
    'acks': 'all',
    'retries': 5,
    'batch.size': 16384,
    'linger.ms': 10
}

producer = Producer(config)

for i in range(1, 6):
    message = f"Reliable Message {i}"
    producer.produce('demo.topic', value=message)
    print("Sent:", message)

producer.flush()

print("All messages delivered!")
