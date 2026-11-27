import os
import time
import json
import random
import threading
import pika


class TemperatureProducer:
    def __init__(self, city: str, host: str):
        self.city = city.lower()
        self.display_city = city.capitalize()
        self.host = host
        self.temp_queue = f"temp_queue_{self.city}"
        self.avg_queue = f"avg_queue_{self.city}"

    def _connect(self):
        while True:
            try:
                params = pika.ConnectionParameters(host=self.host)
                return pika.BlockingConnection(params)
            except pika.exceptions.AMQPConnectionError:
                print(f"[{self.display_city} Producer] Waiting for RabbitMQ...", flush=True)
                time.sleep(3)

    def listen_for_averages(self):
        connection = self._connect()
        channel = connection.channel()
        channel.queue_declare(queue=self.avg_queue, durable=True)

        def callback(ch, method, properties, body):
            data = json.loads(body.decode())
            print(
                f"[{self.display_city} Producer] <-- FEEDBACK: Running Avg = "
                f"{data['average']:.2f}°C (over {data['count']} readings)",
                flush=True
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)

        channel.basic_consume(queue=self.avg_queue, on_message_callback=callback)
        channel.start_consuming()

    def start_producing(self, interval: float = 4.0):
        listener_thread = threading.Thread(target=self.listen_for_averages, daemon=True)
        listener_thread.start()

        connection = self._connect()
        channel = connection.channel()
        channel.queue_declare(queue=self.temp_queue, durable=True)

        print(f"[{self.display_city} Producer] Sensor online. Publishing to '{self.temp_queue}'...", flush=True)

        try:
            while True:
                temperature = round(random.uniform(-2.0, 12.0), 2)
                payload = json.dumps({
                    "city": self.display_city,
                    "temperature": temperature,
                    "timestamp": time.strftime("%H:%M:%S")
                })

                channel.basic_publish(
                    exchange="",
                    routing_key=self.temp_queue,
                    body=payload,
                    properties=pika.BasicProperties(delivery_mode=2)
                )
                print(f"[{self.display_city} Producer] --> SENT: {temperature}°C", flush=True)
                time.sleep(interval)
        except KeyboardInterrupt:
            print(f"[{self.display_city} Producer] Shutting down...")
            connection.close()


if __name__ == "__main__":
    city_env = os.getenv("CITY", "Cluj")
    host_env = os.getenv("RABBITMQ_HOST", "localhost")
    producer = TemperatureProducer(city=city_env, host=host_env)
    producer.start_producing(interval=4.0)
