import json
from urllib.parse import quote
import pika
import requests
from config import Config


class RabbitMQService:
    """Service pembungkus pika & RabbitMQ Management API untuk topologi, publish, consume, dan monitoring."""

    @staticmethod
    def _get_connection():
        """Membuka koneksi blocking ke broker RabbitMQ sesuai konfigurasi."""
        credentials = pika.PlainCredentials(Config.RABBITMQ_USERNAME, Config.RABBITMQ_PASSWORD)
        return pika.BlockingConnection(
            pika.ConnectionParameters(
                host=Config.RABBITMQ_HOST,
                port=Config.RABBITMQ_PORT,
                credentials=credentials,
                heartbeat=600,
            )
        )

    @staticmethod
    def _declare_topology(channel):
        """Mendeklarasikan topic exchange, DLX/DLQ, serta seluruh queue dan routing key binding secara idempoten."""
        channel.exchange_declare(exchange=Config.EXCHANGE_NAME, exchange_type='topic', durable=True)
        channel.exchange_declare(exchange=Config.DLX_NAME, exchange_type='fanout', durable=True)
        channel.queue_declare(queue=Config.DLQ_NAME, durable=True)
        channel.queue_bind(exchange=Config.DLX_NAME, queue=Config.DLQ_NAME)

        queue_args = {'x-dead-letter-exchange': Config.DLX_NAME}
        for cfg in Config.QUEUES.values():
            channel.queue_declare(queue=cfg['queue'], durable=True, arguments=queue_args)
            for routing_key in cfg['bindings']:
                channel.queue_bind(exchange=Config.EXCHANGE_NAME, queue=cfg['queue'], routing_key=routing_key)

    @classmethod
    def setup_topology(cls):
        """Menginisialisasi ulang seluruh exchange, queue, dan binding lalu menutup koneksi."""
        connection = cls._get_connection()
        cls._declare_topology(connection.channel())
        connection.close()

    @classmethod
    def publish_batch(cls, routing_key: str, payloads: list):
        """Mengirim banyak payload JSON menggunakan 1 routing key melalui 1 koneksi."""
        if not payloads:
            return
        connection = cls._get_connection()
        channel = connection.channel()
        cls._declare_topology(channel)
        properties = pika.BasicProperties(delivery_mode=2, content_type='application/json')
        for payload in payloads:
            channel.basic_publish(
                exchange=Config.EXCHANGE_NAME,
                routing_key=routing_key,
                body=json.dumps(payload, default=str),
                properties=properties,
            )
        connection.close()

    @classmethod
    def publish_messages(cls, items: list):
        """Mengirim daftar pasangan (routing_key, payload) dalam 1 koneksi yang sama."""
        if not items:
            return
        connection = cls._get_connection()
        channel = connection.channel()
        cls._declare_topology(channel)
        properties = pika.BasicProperties(delivery_mode=2, content_type='application/json')
        for routing_key, payload in items:
            channel.basic_publish(
                exchange=Config.EXCHANGE_NAME,
                routing_key=routing_key,
                body=json.dumps(payload, default=str),
                properties=properties,
            )
        connection.close()

    @classmethod
    def publish_on_channel(cls, channel, routing_key: str, payload: dict):
        """Mengirim 1 pesan menggunakan channel worker yang sedang aktif agar efisien."""
        channel.basic_publish(
            exchange=Config.EXCHANGE_NAME,
            routing_key=routing_key,
            body=json.dumps(payload, default=str),
            properties=pika.BasicProperties(delivery_mode=2, content_type='application/json'),
        )

    @classmethod
    def consume(cls, role: str, callback_func, prefetch: int = None):
        """Mulai mendengarkan seluruh antrean milik role worker tertentu dengan QoS prefetch."""
        queue_keys = Config.WORKER_ROLES.get(role, [role])
        qos = prefetch if prefetch is not None else Config.PREFETCH
        connection = cls._get_connection()
        channel = connection.channel()
        cls._declare_topology(channel)
        channel.basic_qos(prefetch_count=qos)
        for queue_key in queue_keys:
            cfg = Config.QUEUES[queue_key]
            channel.basic_consume(queue=cfg['queue'], on_message_callback=callback_func)
            print(f"[*] Worker '{role}' listening on '{cfg['queue']}' (bindings: {cfg['bindings']}, prefetch={qos})")
        channel.start_consuming()

    @classmethod
    def _management_api(cls):
        """Mengembalikan base URL dan kredensial Basic Auth untuk RabbitMQ Management HTTP API."""
        base_url = f"http://{Config.RABBITMQ_HOST}:{Config.RABBITMQ_WEB_PORT}/api"
        auth = (Config.RABBITMQ_USERNAME, Config.RABBITMQ_PASSWORD)
        return base_url, auth

    @classmethod
    def get_queue_depths(cls) -> dict:
        """Mengambil jumlah pesan aktif pada setiap queue dari RabbitMQ Management API."""
        base_url, auth = cls._management_api()
        response = requests.get(f"{base_url}/queues", auth=auth, timeout=10)
        response.raise_for_status()
        return {queue['name']: queue.get('messages', 0) for queue in response.json()}

    @classmethod
    def get_queue_details(cls) -> list:
        """Mengambil detail status antrean RabbitMQ (jumlah pesan ready/unacked, consumer, dan state)."""
        base_url, auth = cls._management_api()
        response = requests.get(f"{base_url}/queues", auth=auth, timeout=10)
        response.raise_for_status()
        pipeline_queues = {cfg['queue'] for cfg in Config.QUEUES.values()} | {Config.DLQ_NAME}
        details = []
        for queue in response.json():
            name = queue.get('name', '')
            if name not in pipeline_queues:
                continue
            stats = queue.get('message_stats') or {}
            details.append({
                'name': name,
                'state': queue.get('state', 'unknown'),
                'messages': queue.get('messages', 0),
                'messages_ready': queue.get('messages_ready', 0),
                'messages_unacknowledged': queue.get('messages_unacknowledged', 0),
                'consumers': queue.get('consumers', 0),
                'publish_rate': (stats.get('publish_details') or {}).get('rate', 0.0),
                'deliver_rate': (stats.get('deliver_get_details') or {}).get('rate', 0.0),
            })
        return sorted(details, key=lambda item: item['name'])

    @classmethod
    def purge_all_queues(cls):
        """Mengosongkan isi seluruh queue di RabbitMQ sebelum memulai pengujian benchmark."""
        base_url, auth = cls._management_api()
        response = requests.get(f"{base_url}/queues", auth=auth, timeout=10)
        response.raise_for_status()
        for queue in response.json():
            vhost = quote(queue.get('vhost', '/'), safe='')
            name = quote(queue['name'], safe='')
            requests.delete(f"{base_url}/queues/{vhost}/{name}/contents", auth=auth, timeout=10)
