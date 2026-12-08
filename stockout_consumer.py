import json
import os
import psycopg

from confluent_kafka import Consumer, KafkaException


def main():
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        "group.id": "inventory-stockout-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })

    try:
        consumer.subscribe(["inventory.updated"])

        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue

            error = message.error()
            if error is not None:
                raise KafkaException(error)

            event = json.loads(message.value())
            if event["previous_quantity"] > 0 and event["quantity"] == 0:
                with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
                    inserted = conn.execute(
                        """
                        INSERT INTO stockout_events (event_id, store_id, sku)
                        VALUES (%s::uuid, %s, %s)
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING event_id
                        """,
                        (event["event_id"], event["store_id"], event["sku"]),
                    ).fetchone()

                status = "SOLD_OUT" if inserted else "DUPLICATE"
                print(
                    f"{status} store={event['store_id']} sku={event['sku']} "
                    f"event_id={event['event_id']}",
                    flush=True,
                )

            consumer.commit(message=message, asynchronous=False)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
