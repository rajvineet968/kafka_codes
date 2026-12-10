from confluent_kafka import Consumer

config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'my-python-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(config)

consumer.subscribe(['demo.topic'])

print("Waiting for messages...")

try:
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print("Error:", msg.error())
            continue

        print("Received:", msg.value().decode('utf-8'))

except KeyboardInterrupt:
    print("Consumer stopped")

finally:
    consumer.close()