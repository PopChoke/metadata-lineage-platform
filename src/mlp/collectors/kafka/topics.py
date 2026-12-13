"""Collect structural topic metadata."""

from .models import Topic


def collect_topics(client, timeout: float) -> tuple[str | None, list[Topic]]:
    metadata = client.list_topics(timeout=timeout)
    topics = []
    for name, topic in sorted(metadata.topics.items()):
        if topic.error is not None:
            from confluent_kafka import KafkaException

            raise KafkaException(topic.error)
        for partition in topic.partitions.values():
            if partition.error is not None:
                from confluent_kafka import KafkaException

                raise KafkaException(partition.error)
        replication_factors = sorted(
            {len(partition.replicas) for partition in topic.partitions.values()}
        )
        topics.append(Topic(name, len(topic.partitions), replication_factors))
    return metadata.cluster_id, topics
