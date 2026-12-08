"""Definisi seluruh endpoint web UI dan HTTP REST API untuk monitoring, provisioning, trigger, dan analisa."""
from flask import Blueprint
from controllers.ETLController import ETLController

api = Blueprint('api', __name__)

# Halaman utama dashboard UI (HTML + Tailwind CSS)
api.route('/', methods=['GET'])(ETLController.dashboard)

# Cek status layanan dan daftar endpoint API dalam format JSON
api.route('/api/health', methods=['GET'])(ETLController.health_check)

# Dry-run extract + transform tanpa menyimpan ke DB atau RabbitMQ (?mode=poll|replay&limit=20)
api.route('/api/preview/<source>', methods=['GET'])(ETLController.preview)

# Memicu job extract secara manual ke RabbitMQ untuk sumber bmkg | usgs | gdacs (?mode=poll|replay|api_full)
api.route('/trigger/<source>', methods=['POST', 'GET'])(ETLController.trigger)

# Mengambil data gempa terstandarisasi dan hasil NLP terbaru dari tabel seismic_records
api.route('/api/earthquakes', methods=['GET'])(ETLController.recent)

# Mengambil kejadian gempa kanonik hasil entity matching lintas sumber (?min_sources=1|2&limit=20)
api.route('/api/events', methods=['GET'])(ETLController.events)

# Mengambil peringatan dampak gempa dari GDACS beserta klasifikasi dampaknya
api.route('/api/alerts', methods=['GET'])(ETLController.alerts)

# Mengambil laporan guncangan dirasakan (skala MMI per wilayah) hasil ekstraksi NLP BMKG
api.route('/api/felt', methods=['GET'])(ETLController.felt)

# Menghitung top kata kunci lokasi paling khas menggunakan TF-IDF + stopword Sastrawi
api.route('/api/nlp/tfidf', methods=['GET'])(ETLController.tfidf)

# Mengambil ringkasan statistik jumlah data per sumber, hasil matching, serta metrik throughput/latensi
api.route('/api/stats', methods=['GET'])(ETLController.stats)

# Memantau jumlah pesan ringkas pada setiap queue RabbitMQ
api.route('/api/queues', methods=['GET'])(ETLController.queues)

# Memantau detail antrean RabbitMQ (ready, unacked, consumer aktif, rate publish/deliver)
api.route('/api/queues/details', methods=['GET'])(ETLController.queue_details)

# Mengosongkan isi seluruh antrean RabbitMQ secara manual
api.route('/api/queues/purge', methods=['POST'])(ETLController.purge_queues)

# Memantau ketersediaan dataset lokal, jumlah baris tiap tabel DB, dan status task latar belakang
api.route('/api/provisioning/status', methods=['GET'])(ETLController.provisioning_status)

# Memicu unduh dataset (all | regions | usgs | gdacs | bmkg) secara asinkron
api.route('/api/provisioning/download', methods=['POST'])(ETLController.provisioning_download)

# Menjalankan migrasi 6 tabel DB dan setup topologi RabbitMQ secara manual
api.route('/api/provisioning/migrate', methods=['POST'])(ETLController.provisioning_migrate)

# Mengosongkan seluruh tabel DB dan antrean RabbitMQ (reset bersih)
api.route('/api/provisioning/reset', methods=['POST'])(ETLController.provisioning_reset)

# Mengambil hasil benchmark Skenario A-D yang tersimpan di results.csv
api.route('/api/benchmark/results', methods=['GET'])(ETLController.benchmark_results)

# Menjalankan skenario benchmark (baseline atau rabbitmq) dari UI
api.route('/api/benchmark/run', methods=['POST'])(ETLController.benchmark_run)
