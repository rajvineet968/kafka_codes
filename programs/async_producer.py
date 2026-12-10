
from confluent_kafka import Producer

# Kafka configuration
config = {
    'bootstrap.servers': 'localhost:9092'
}

# Create producer
producer = Producer(config)

# Callback function
def delivery_report(err, msg):
    if err is not None:
        print("Message delivery failed:", err)
    else:
        print(
            "Message delivered successfully:",
            msg.value().decode('utf-8'),
            "to topic:", msg.topic()
        )

# Send messages asynchronously
producer.produce(
    topic='demo.topic',
    value='Hello World 1',
    callback=delivery_report
)

producer.produce(
    topic='demo.topic',
    value='Hello World 2',
    callback=delivery_report
)

# Process delivery callbacks and wait for delivery
producer.flush()

print("All messages processed!")
