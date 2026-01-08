import json
import os
import time
from kafka import KafkaConsumer
from opensearchpy import OpenSearch, helpers

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
KAFKA_TOPIC = os.environ["KAFKA_TOPIC"]
OPENSEARCH_URL = os.environ["OPENSEARCH_URL"]
OPENSEARCH_INDEX = os.environ["OPENSEARCH_INDEX"]

client = OpenSearch(OPENSEARCH_URL)


def ensure_index():
    if client.indices.exists(index=OPENSEARCH_INDEX):
        return
    client.indices.create(
        index=OPENSEARCH_INDEX,
        body={
            "settings": {"index": {"number_of_shards": 1, "number_of_replicas": 0}},
            "mappings": {
                "properties": {
                    "event_id": {"type": "keyword"},
                    "user_id": {"type": "keyword"},
                    "ts": {"type": "long"},
                    "payload": {"type": "text"},
                }
            },
        },
    )


def main():
    ensure_index()

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[KAFKA_BOOTSTRAP],
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=1000,
    )

    buffer = []
    while True:
        polled_any = False
        for msg in consumer:
            polled_any = True
            doc = msg.value
            buffer.append(
                {"_index": OPENSEARCH_INDEX, "_id": doc.get("event_id"), "_source": doc}
            )

            if len(buffer) >= 200:
                helpers.bulk(client, buffer)
                buffer.clear()

        if buffer:
            helpers.bulk(client, buffer)
            buffer.clear()

        if not polled_any:
            time.sleep(0.5)


if __name__ == "__main__":
    main()
