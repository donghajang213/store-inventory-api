import json
import os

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
                print(
                    f"SOLD_OUT store={event['store_id']} sku={event['sku']} "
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
