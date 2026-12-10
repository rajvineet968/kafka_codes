
from confluent_kafka import Consumer

config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'my-group',
    'enable.auto.commit': False
}

consumer = Consumer(config)

consumer.subscribe(['demo.topic'])

print("Waiting for messages...")

while True:
    msg = consumer.poll(1.0)

    if msg is None:
        continue

    if msg.error():
        print("Error:", msg.error())
        continue

    print("Processing:", msg.value().decode('utf-8'))

    consumer.commit(message=msg, asynchronous=False)

    print("Offset committed!")
