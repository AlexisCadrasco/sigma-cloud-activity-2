import json
import os
import time

import pika
import psycopg


RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "sigma")
RABBITMQ_PASSWORD = os.getenv(
    "RABBITMQ_PASSWORD",
    "sigma_dev_password",
)

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_DB = os.getenv("POSTGRES_DB", "sigma")
POSTGRES_USER = os.getenv("POSTGRES_USER", "sigma")
POSTGRES_PASSWORD = os.getenv(
    "POSTGRES_PASSWORD",
    "sigma_dev_password",
)

QUEUE_NAME = "sigma.notifications"


def create_table():
    with psycopg.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                CREATE TABLE IF NOT EXISTS notifications (
                    id BIGSERIAL PRIMARY KEY,
                    event_id VARCHAR(100) NOT NULL,
                    event_type VARCHAR(100) NOT NULL,
                    recipient VARCHAR(255) NOT NULL,
                    message TEXT NOT NULL,
                    notification_type VARCHAR(100) NOT NULL,
                    occurred_at TIMESTAMPTZ NOT NULL,
                    processed_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
                );
                """
            )

        connection.commit()


def process_event(event):
    data = event["data"]

    with psycopg.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO notifications (
                    event_id,
                    event_type,
                    recipient,
                    message,
                    notification_type,
                    occurred_at
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING;
                """,
                (
                    event["event_id"],
                    event["event_type"],
                    data["recipient"],
                    data["message"],
                    data["type"],
                    event["occurred_at"],
                ),
            )

        connection.commit()


def callback(channel, method, properties, body):
    try:
        event = json.loads(body)

        print(
            json.dumps(
                {
                    "level": "INFO",
                    "event": "notification.processing",
                    "event_id": event["event_id"],
                    "event_type": event["event_type"],
                }
            )
        )

        process_event(event)

        print(
            json.dumps(
                {
                    "level": "INFO",
                    "event": "notification.processed",
                    "event_id": event["event_id"],
                }
            )
        )

        channel.basic_ack(
            delivery_tag=method.delivery_tag
        )

    except Exception as error:
        print(
            json.dumps(
                {
                    "level": "ERROR",
                    "event": "notification.processing_failed",
                    "error": str(error),
                }
            )
        )

        channel.basic_nack(
            delivery_tag=method.delivery_tag,
            requeue=False,
        )


def main():
    print("Starting SIGMA Cloud Worker...")

    create_table()

    credentials = pika.PlainCredentials(
        RABBITMQ_USER,
        RABBITMQ_PASSWORD,
    )

    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        credentials=credentials,
    )

    while True:
        try:
            connection = pika.BlockingConnection(
                parameters
            )

            channel = connection.channel()

            channel.queue_declare(
                queue=QUEUE_NAME,
                durable=True,
                arguments={
                        "x-dead-letter-exchange": "sigma.dlx",
                        "x-dead-letter-routing-key": "sigma.notifications.failed",
                },
            )

            channel.basic_qos(
                prefetch_count=1
            )

            channel.basic_consume(
                queue=QUEUE_NAME,
                on_message_callback=callback,
            )

            print(
                f"Worker listening on queue: {QUEUE_NAME}"
            )

            channel.start_consuming()

        except Exception as error:
            print(
                f"Worker connection error: {error}. "
                "Retrying in 5 seconds..."
            )

            time.sleep(5)


if __name__ == "__main__":
    main()