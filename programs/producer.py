from confluent_kafka import Producer

# Kafka configuration
config = {
    'bootstrap.servers': 'localhost:9092'
}

# Create producer
producer = Producer(config)

# Send message
producer.produce(
    topic='demo.topic',
    value='Hello from Python Producer!'
)

# Make sure message is delivered
producer.flush()

print("Message sent successfully!")