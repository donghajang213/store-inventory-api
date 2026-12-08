import json
import os
from time import sleep

import psycopg
from confluent_kafka import KafkaException, Producer


def publish_next(conn, producer):
    with conn.transaction():
        row = conn.execute(
            """
            SELECT outbox_id, event_id, payload
            FROM inventory_outbox
            WHERE published_at IS NULL
            ORDER BY outbox_id
            LIMIT 1
            FOR UPDATE
            """
        ).fetchone()
        if row is None:
            return False

        outbox_id, event_id, event = row
        delivery_results = []

        def on_delivery(error, _message):
            delivery_results.append(error)

        producer.produce(
            "inventory.updated",
            key=f"{event['store_id']}:{event['sku']}",
            value=json.dumps(event).encode("utf-8"),
            on_delivery=on_delivery,
        )
        producer.flush(3)

        if not delivery_results:
            raise TimeoutError("Kafka delivery was not confirmed")
        if delivery_results[0] is not None:
            raise KafkaException(delivery_results[0])

        conn.execute(
            "UPDATE inventory_outbox SET published_at = now() WHERE outbox_id = %s",
            (outbox_id,),
        )

    print(f"PUBLISHED event_id={event_id}", flush=True)
    return True


def main():
    producer = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        "message.timeout.ms": 2000,
    })

    with psycopg.connect(os.environ["DATABASE_URL"], autocommit=True) as conn:
        while True:
            try:
                if not publish_next(conn, producer):
                    sleep(1)
            except (KafkaException, TimeoutError, BufferError) as error:
                print(f"RETRY {error}", flush=True)
                sleep(2)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
