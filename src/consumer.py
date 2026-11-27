import os
import time
import json
import pika


class TemperatureConsumer:
    def __init__(self, city: str, host: str):
        self.city = city.lower()
        self.display_city = city.capitalize()
        self.host = host
        self.temp_queue = f"temp_queue_{self.city}"
        self.avg_queue = f"avg_queue_{self.city}"
        self.total_temp = 0.0
        self.reading_count = 0

    def _connect(self):
        while True:
            try:
                params = pika.ConnectionParameters(host=self.host)
                return pika.BlockingConnection(params)
            except pika.exceptions.AMQPConnectionError:
                print(f"[{self.display_city} Consumer] Waiting for RabbitMQ...", flush=True)
                time.sleep(3)

    def start_consuming(self):
        connection = self._connect()
        channel = connection.channel()
        channel.queue_declare(queue=self.temp_queue, durable=True)
        channel.queue_declare(queue=self.avg_queue, durable=True)
        channel.basic_qos(prefetch_count=1)

        def on_temperature_received(ch, method, properties, body):
            data = json.loads(body.decode())
            temp = data["temperature"]
            timestamp = data["timestamp"]

            self.total_temp += temp
            self.reading_count += 1
            current_avg = self.total_temp / self.reading_count

            print(
                f"[{self.display_city} Consumer] RECEIVED at {timestamp}: {temp}°C | "
                f"Computed Avg: {current_avg:.2f}°C",
                flush=True
            )

            avg_payload = json.dumps({
                "city": self.display_city,
                "average": current_avg,
                "count": self.reading_count
            })
            ch.basic_publish(
                exchange="",
                routing_key=self.avg_queue,
                body=avg_payload,
                properties=pika.BasicProperties(delivery_mode=2)
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)

        channel.basic_consume(
            queue=self.temp_queue,
            on_message_callback=on_temperature_received
        )

        print(f"[{self.display_city} Consumer] Waiting for messages on '{self.temp_queue}'...", flush=True)
        try:
            channel.start_consuming()
        except KeyboardInterrupt:
            print(f"[{self.display_city} Consumer] Shutting down...")
            connection.close()


if __name__ == "__main__":
    city_env = os.getenv("CITY", "Cluj")
    host_env = os.getenv("RABBITMQ_HOST", "localhost")
    consumer = TemperatureConsumer(city=city_env, host=host_env)
    consumer.start_consuming()
