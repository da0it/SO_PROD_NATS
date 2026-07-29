from typing import Dict
from confluent_kafka import Producer, TopicCollection

class KafkaProducerClient():
    def __init__(self, config):
        self.producer = Producer(config)

    def delivery_report(self, err, msg):
        if err is not None:
            print(f'Message delivery failed: {err}')
        else:
            print(f'Message delivered to {msg.topic()} [{msg.partition()}]')

    def produce_event(self, topic: str, value):
        self.producer.produce(topic, value, callback=self.delivery_report)
        self.producer.flush()