"""Entry point worker RabbitMQ yang menjalankan 1 peran pipeline sesuai env WORKER_ROLE."""
import json
import os
import time
from config import Config
from services.ETLService import ETLService
from services.RabbitMQService import RabbitMQService

ROLE = os.getenv('WORKER_ROLE', 'transform').lower()  # extract | transform | nlp | match | load | archive


def on_message(channel, method, properties, body):
    """Callback setiap pesan masuk: proses sesuai role, publish pesan lanjutan, lalu ack/nack."""
    try:
        message = json.loads(body)
        outgoing_messages, log_info = ETLService.handle_worker_message(ROLE, message)
        for routing_key, payload in outgoing_messages:
            RabbitMQService.publish_on_channel(channel, routing_key, payload)
        print(f"[WORKER:{ROLE}] {log_info}")
        channel.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as error:
        print(f"[WORKER:{ROLE} ERROR] {error}")
        # Tolak tanpa requeue agar pesan bermasalah otomatis dialihkan ke DLX (queue_dead_letter)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


if __name__ == '__main__':
    # Worker match memakai prefetch=1 agar pencocokan lintas sumber tetap berurutan dan konsisten
    prefetch = 1 if ROLE == 'match' else Config.PREFETCH
    print(f"[*] Starting worker role='{ROLE}' (prefetch={prefetch})...")
    while True:
        try:
            RabbitMQService.consume(ROLE, on_message, prefetch=prefetch)
        except Exception as error:
            print(f"[WORKER:{ROLE} RECONNECT] {error}")
            time.sleep(3)
