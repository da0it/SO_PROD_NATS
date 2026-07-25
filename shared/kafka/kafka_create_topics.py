from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException, KafkaError

from topics import SystemTopics

def create_kafka_topics() -> None:
    admin_client = AdminClient({
        "bootstrap.servers": "localhost:9092"
    })

    PARTITIONS_COUNT = 1
    REPLICATION_FACTOR = 1
    topics = []

    for topic in SystemTopics:
        topics.append(
            NewTopic(
                topic=topic,
                num_partitions=PARTITIONS_COUNT,
                replication_factor=REPLICATION_FACTOR,
            )
        )

    futures = admin_client.create_topics(topics)

    for topic_name, future in futures.items():
        try:
            future.result()
            print(f"Topic created: {topic_name}")

        except KafkaException as error:
            kafka_error = error.args[0]

            if kafka_error.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"Topic already exists: {topic_name}")
            else:
                raise