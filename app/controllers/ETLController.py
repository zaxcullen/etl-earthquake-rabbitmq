import threading
from flask import jsonify, render_template, request
from models.Alert import Alert
from models.EarthQuake import EarthQuake
from models.Event import Event
from services.ETLService import ETLService
from services.NLPService import NLPService
from services.ProvisioningService import ProvisioningService
from services.RabbitMQService import RabbitMQService

RUNNERS = {'bmkg': ETLService.run_bmkg, 'gdacs': ETLService.run_gdacs, 'usgs': ETLService.run_usgs}


class ETLController:
    """Controller Flask yang menangani dashboard UI serta seluruh endpoint API monitoring dan provisioning."""

    @staticmethod
    def dashboard():
        """Menampilkan halaman web dashboard HTML + Tailwind CSS untuk monitoring, provisioning, dan analisa."""
        return render_template('dashboard.html')

    @staticmethod
    def health_check():
        """Mengembalikan status kesehatan service serta daftar dokumentasi endpoint API dalam format JSON."""
        return jsonify({
            'service': 'QuakeSync ETL Pipeline - BMKG / USGS / GDACS',
            'status': 'running',
            'endpoints': {
                'dashboard': 'GET /',
                'health': 'GET /api/health',
                'preview': 'GET /api/preview/<bmkg|usgs|gdacs>?mode=poll|replay&limit=20',
                'trigger': 'POST /trigger/<bmkg|usgs|gdacs>?mode=poll|replay',
                'earthquakes': 'GET /api/earthquakes?limit=20',
                'events': 'GET /api/events?min_sources=1&limit=20',
                'alerts': 'GET /api/alerts?limit=20',
                'felt': 'GET /api/felt?limit=20',
                'tfidf': 'GET /api/nlp/tfidf?limit=20',
                'stats': 'GET /api/stats',
                'queues': 'GET /api/queues',
                'queue_details': 'GET /api/queues/details',
                'provisioning': 'GET /api/provisioning/status',
                'benchmark_results': 'GET /api/benchmark/results',
            },
        }), 200

    @staticmethod
    def preview(source):
        """Menjalankan dry-run extract dan transform untuk 1 sumber tanpa mengirim pesan ke RabbitMQ."""
        try:
            mode = request.args.get('mode', 'poll')
            limit = int(request.args.get('limit', 20))
            data = ETLService.preview(source, mode=mode, limit=limit)
            return jsonify({'status': 'success', 'total': len(data), 'data': data}), 200
        except Exception as error:
            return jsonify({'status': 'error', 'detail': str(error)}), 500

    @staticmethod
    def trigger(source):
        """Memicu pengiriman job extract ke antrean RabbitMQ untuk sumber tertentu."""
        source_key = source.lower()
        runner = RUNNERS.get(source_key)
        if not runner:
            return jsonify({'status': 'error', 'message': 'unknown source'}), 404
        mode = request.args.get('mode', 'poll')
        if source_key == 'usgs' and mode == 'replay':
            # Replay 2 tahun mempublish ratusan job harian, jalankan di background thread agar HTTP tidak timeout
            threading.Thread(target=lambda: runner(mode=mode), daemon=True).start()
            return jsonify({'status': 'started', 'source': 'USGS', 'mode': mode}), 202
        try:
            return jsonify({
                'status': 'success',
                'source': source.upper(),
                'mode': mode,
                'jobs_published': runner(mode=mode),
            }), 200
        except Exception as error:
            return jsonify({'status': 'error', 'detail': str(error)}), 500

    @staticmethod
    def recent():
        """Mengembalikan daftar record seismik terbaru dari tabel seismic_records."""
        return jsonify(EarthQuake.get_recent(int(request.args.get('limit', 20)))), 200

    @staticmethod
    def events():
        """Mengembalikan daftar kejadian gempa kanonik beserta tautan sumber dari tabel events & event_links."""
        limit = int(request.args.get('limit', 20))
        min_sources = int(request.args.get('min_sources', 1))
        return jsonify(Event.get_recent(limit=limit, min_sources=min_sources)), 200

    @staticmethod
    def alerts():
        """Mengembalikan daftar peringatan dampak GDACS terbaru dari tabel alerts."""
        return jsonify(Alert.get_recent(int(request.args.get('limit', 20)))), 200

    @staticmethod
    def felt():
        """Mengembalikan daftar wilayah yang merasakan guncangan (skala MMI) dari tabel felt_reports."""
        return jsonify(EarthQuake.get_felt_reports(int(request.args.get('limit', 20)))), 200

    @staticmethod
    def tfidf():
        """Mengembalikan kata kunci lokasi teratas berdasarkan analisis TF-IDF seluruh deskripsi gempa."""
        return jsonify(NLPService.tfidf_top_keywords(int(request.args.get('limit', 20)))), 200

    @staticmethod
    def stats():
        """Mengembalikan statistik agregat per sumber, hasil entity matching, dan metrik latensi/throughput."""
        return jsonify({
            'seismic_by_source': EarthQuake.get_summary_stats(),
            'matched_events': Event.get_match_stats(),
            'usgs_benchmark_metrics': EarthQuake.get_benchmark_metrics('usgs'),
        }), 200

    @staticmethod
    def queues():
        """Mengembalikan kedalaman antrean RabbitMQ saat ini lewat Management HTTP API."""
        try:
            return jsonify(RabbitMQService.get_queue_depths()), 200
        except Exception as error:
            return jsonify({'status': 'error', 'detail': str(error)}), 500

    @staticmethod
    def queue_details():
        """Mengembalikan detail antrean RabbitMQ (ready, unacked, consumer, rate) untuk dashboard live."""
        try:
            return jsonify(RabbitMQService.get_queue_details()), 200
        except Exception as error:
            return jsonify({'status': 'error', 'detail': str(error)}), 500

    @staticmethod
    def purge_queues():
        """Mengosongkan seluruh antrean pesan di RabbitMQ secara manual."""
        try:
            RabbitMQService.purge_all_queues()
            return jsonify({'status': 'ok', 'message': 'Seluruh queue RabbitMQ dikosongkan.'}), 200
        except Exception as error:
            return jsonify({'status': 'error', 'detail': str(error)}), 500

    @staticmethod
    def provisioning_status():
        """Mengembalikan status dataset lokal, jumlah baris tiap tabel DB, dan status task provisioning/benchmark."""
        return jsonify(ProvisioningService.get_status()), 200

    @staticmethod
    def provisioning_download():
        """Memicu pengunduhan dataset historis atau referensi wilayah di background."""
        payload = request.get_json(silent=True) or {}
        target = request.args.get('target') or payload.get('target', 'all')
        try:
            return jsonify(ProvisioningService.start_download(target)), 202
        except ValueError as error:
            return jsonify({'status': 'error', 'detail': str(error)}), 400

    @staticmethod
    def provisioning_migrate():
        """Menjalankan migrasi 6 tabel PostgreSQL dan inisialisasi topologi RabbitMQ."""
        try:
            return jsonify(ProvisioningService.run_migrations()), 200
        except Exception as error:
            return jsonify({'status': 'error', 'detail': str(error)}), 500

    @staticmethod
    def provisioning_reset():
        """Mengosongkan seluruh isi tabel database dan antrean RabbitMQ."""
        try:
            return jsonify(ProvisioningService.reset_pipeline()), 200
        except Exception as error:
            return jsonify({'status': 'error', 'detail': str(error)}), 500

    @staticmethod
    def benchmark_results():
        """Mengembalikan daftar hasil eksekusi benchmark yang tersimpan pada results.csv."""
        return jsonify(ProvisioningService.get_benchmark_results()), 200

    @staticmethod
    def benchmark_run():
        """Memicu skenario benchmark (baseline atau rabbitmq) secara asinkron."""
        payload = request.get_json(silent=True) or {}
        mode = payload.get('mode', 'baseline')
        label = payload.get('label', 'B_1worker')
        raw_days = payload.get('max_days')
        max_days = int(raw_days) if raw_days not in (None, '', 0, 'all') else None
        interval = float(payload.get('interval', 0.01))
        try:
            return jsonify(ProvisioningService.start_benchmark(mode=mode, label=label, max_days=max_days, interval=interval)), 202
        except ValueError as error:
            return jsonify({'status': 'error', 'detail': str(error)}), 400
