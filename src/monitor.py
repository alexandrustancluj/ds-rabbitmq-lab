import json
import pika


def start_monitor():
    # Connect to the Dockerized RabbitMQ via the exposed host port (localhost:5672)
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="localhost", port=5672))
    channel = connection.channel()

    # Ensure both average queues exist
    queues = ["avg_queue_cluj", "avg_queue_mures"]
    for q in queues:
        channel.queue_declare(queue=q, durable=True)

    def on_message(ch, method, properties, body):
        data = json.loads(body.decode())
        print(
            f"[LIVE MONITOR] {data['city']:<6} | "
            f"Avg: {data['average']:>6.2f}°C | "
            f"Samples: {data['count']}"
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    # Subscribe to both queues on the same channel
    for q in queues:
        channel.basic_consume(queue=q, on_message_callback=on_message)

    print("Connected to Docker RabbitMQ on localhost:5672. Listening for averages (Ctrl+C to stop)...")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\nMonitor stopped.")
        connection.close()


if __name__ == "__main__":
    start_monitor()
