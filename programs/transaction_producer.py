
from confluent_kafka import Producer

config = {
    'bootstrap.servers': 'localhost:9092',
    'transactional.id': 'transaction-producer-1'
}

producer = Producer(config)

producer.init_transactions()

producer.begin_transaction()

producer.produce('demo.topic', value='Transaction Message 1')
producer.produce('demo.topic', value='Transaction Message 2')
producer.produce('demo.topic', value='Transaction Message 3')

producer.commit_transaction()

print("Transaction committed successfully!")
