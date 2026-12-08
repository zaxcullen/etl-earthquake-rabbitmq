"""ProvisioningService: status dataset, pengunduhan data, migrasi, reset, dan runner benchmark dari UI."""
import json
import pathlib
import threading
from datetime import datetime, timezone
import pandas as pd

import benchmark
import db
import download_data
from config import Config
from services.RabbitMQService import RabbitMQService

RAW_DIR = pathlib.Path(Config.RAW_DATA_DIR)
RES_FILE = pathlib.Path(__file__).resolve().parent.parent / 'resources' / 'wilayah_indonesia.json'
RESULTS_CSV = benchmark.RESULTS_DIR / 'results.csv'


def _count_table(table_name: str) -> int:
    """Menghitung total baris pada tabel PostgreSQL secara aman (mengembalikan 0 jika tabel belum ada)."""
    try:
        row = db.run(f"SELECT COUNT(*) FROM {table_name};", fetch='one')
        return int(row[0]) if row else 0
    except Exception:
        return 0


class ProvisioningService:
    """Service untuk manajemen dataset lokal, inisialisasi DB/broker, dan eksekusi benchmark asinkron."""

    _lock = threading.Lock()
    _download_state = {'status': 'idle', 'target': None, 'message': 'Belum ada proses berjalan', 'updated_at': None}
    _benchmark_state = {'status': 'idle', 'label': None, 'message': 'Siap dijalankan', 'updated_at': None}

    @classmethod
    def get_status(cls) -> dict:
        """Mengumpulkan status file dataset di disk, jumlah baris tiap tabel DB, dan status task latar belakang."""
        usgs_dir = RAW_DIR / 'usgs'
        bmkg_dir = RAW_DIR / 'bmkg'
        gdacs_file = RAW_DIR / 'gdacs' / 'gdacs_eq_2th.geojson'

        region_count = 0
        if RES_FILE.exists():
            try:
                region_count = len(json.loads(RES_FILE.read_text(encoding='utf-8')))
            except Exception:
                region_count = 0

        usgs_counts = {
            'csv': len(list(usgs_dir.glob('*.csv'))) if usgs_dir.exists() else 0,
            'geojson': len(list(usgs_dir.glob('*.geojson'))) if usgs_dir.exists() else 0,
            'xml': len(list(usgs_dir.glob('*.xml'))) if usgs_dir.exists() else 0,
        }
        bmkg_count = len(list(bmkg_dir.glob('*'))) if bmkg_dir.exists() else 0

        tables = {
            name: _count_table(name)
            for name in ('raw_archive', 'seismic_records', 'felt_reports', 'alerts', 'events', 'event_links')
        }

        return {
            'datasets': {
                'regions_count': region_count,
                'usgs_files': usgs_counts,
                'usgs_total_files': sum(usgs_counts.values()),
                'gdacs_exists': gdacs_file.exists(),
                'gdacs_size_kb': round(gdacs_file.stat().st_size / 1024, 1) if gdacs_file.exists() else 0.0,
                'bmkg_snapshot_files': bmkg_count,
            },
            'tables': tables,
            'download_task': dict(cls._download_state),
            'benchmark_task': dict(cls._benchmark_state),
        }

    @classmethod
    def start_download(cls, target: str = 'all') -> dict:
        """Memulai proses unduh dataset secara asinkron di background thread sesuai target yang dipilih."""
        valid = {'all', 'regions', 'usgs', 'gdacs', 'bmkg'}
        if target not in valid:
            raise ValueError(f"Target harus salah satu dari {sorted(valid)}")

        with cls._lock:
            if cls._download_state['status'] == 'running':
                return dict(cls._download_state)
            cls._download_state = {
                'status': 'running',
                'target': target,
                'message': f"Sedang mengunduh dataset '{target}'...",
                'updated_at': datetime.now(timezone.utc).isoformat(),
            }

        def _worker():
            try:
                if target in ('all', 'regions'):
                    download_data.download_regions()
                if target in ('all', 'gdacs'):
                    download_data.download_gdacs()
                if target in ('all', 'bmkg'):
                    download_data.download_bmkg()
                if target in ('all', 'usgs'):
                    download_data.download_usgs()
                cls._download_state = {
                    'status': 'done',
                    'target': target,
                    'message': f"Unduh dataset '{target}' selesai.",
                    'updated_at': datetime.now(timezone.utc).isoformat(),
                }
            except Exception as error:
                cls._download_state = {
                    'status': 'error',
                    'target': target,
                    'message': str(error),
                    'updated_at': datetime.now(timezone.utc).isoformat(),
                }

        threading.Thread(target=_worker, daemon=True).start()
        return dict(cls._download_state)

    @staticmethod
    def run_migrations() -> dict:
        """Menjalankan migrasi seluruh tabel PostgreSQL dan setup topologi queue RabbitMQ."""
        benchmark.RawArchive.run_migration()
        benchmark.EarthQuake.run_migration()
        benchmark.Alert.run_migration()
        benchmark.Event.run_migration()
        RabbitMQService.setup_topology()
        return {'status': 'ok', 'message': 'Migrasi 6 tabel PostgreSQL & topologi RabbitMQ siap.'}

    @staticmethod
    def reset_pipeline() -> dict:
        """Mengosongkan seluruh isi tabel database, state matching, dan antrean RabbitMQ."""
        benchmark.reset_state()
        return {'status': 'ok', 'message': 'Database dan seluruh antrean RabbitMQ berhasil dikosongkan.'}

    @classmethod
    def start_benchmark(cls, mode: str = 'baseline', label: str = 'B_1worker',
                        max_days: int = 30, interval: float = 0.01) -> dict:
        """Menjalankan skenario benchmark (baseline atau rabbitmq) di background thread agar UI tetap responsif."""
        if mode not in ('baseline', 'rabbitmq'):
            raise ValueError("Mode benchmark harus 'baseline' atau 'rabbitmq'")

        with cls._lock:
            if cls._benchmark_state['status'] == 'running':
                return dict(cls._benchmark_state)
            cls._benchmark_state = {
                'status': 'running',
                'label': 'A_baseline' if mode == 'baseline' else label,
                'message': f"Menjalankan benchmark {mode} ({max_days or 'all'} hari)...",
                'updated_at': datetime.now(timezone.utc).isoformat(),
            }

        def _worker():
            try:
                if mode == 'baseline':
                    result = benchmark.run_baseline(max_days=max_days)
                else:
                    result = benchmark.run_rabbitmq(label=label, replay_interval=interval, max_days=max_days)
                benchmark.plot_summary()
                cls._benchmark_state = {
                    'status': 'done',
                    'label': result['scenario'],
                    'message': f"Selesai: throughput={result['throughput']} rec/s, P95={result['latency_p95']}s",
                    'updated_at': datetime.now(timezone.utc).isoformat(),
                }
            except Exception as error:
                cls._benchmark_state = {
                    'status': 'error',
                    'label': label,
                    'message': str(error),
                    'updated_at': datetime.now(timezone.utc).isoformat(),
                }

        threading.Thread(target=_worker, daemon=True).start()
        return dict(cls._benchmark_state)

    @staticmethod
    def get_benchmark_results() -> list:
        """Membaca ringkasan hasil skenario benchmark yang tersimpan pada results.csv."""
        if not RESULTS_CSV.exists():
            return []
        df = pd.read_csv(RESULTS_CSV)
        return df.fillna(0).to_dict(orient='records')
