from datetime import datetime, timedelta, timezone
from flask import Flask
from apscheduler.schedulers.background import BackgroundScheduler
from config import Config
from routes.api import api
from models.Alert import Alert
from models.EarthQuake import EarthQuake
from models.Event import Event
from models.RawArchive import RawArchive
from services.ETLService import ETLService
from services.ExtractService import ExtractService
from services.RabbitMQService import RabbitMQService


def _safe_job(name, fn):
    """Membungkus fungsi job scheduler agar error tercatat di log tanpa menghentikan scheduler."""
    def wrapper():
        try:
            print(f"[{datetime.now()}] [SCHEDULER] {name}: {fn()}")
        except Exception as error:
            print(f"[{datetime.now()}] [SCHEDULER ERROR] {name}: {error}")
    return wrapper


def create_app():
    """Inisialisasi aplikasi Flask, migrasi DB, topologi RabbitMQ, dan background scheduler."""
    app = Flask(__name__)
    app.register_blueprint(api)

    # Pastikan seluruh tabel dan topologi antrean tersedia sebelum scheduler atau worker berjalan
    RawArchive.run_migration()
    EarthQuake.run_migration()
    Alert.run_migration()
    Event.run_migration()
    RabbitMQService.setup_topology()

    if not Config.BENCHMARK:
        scheduler = BackgroundScheduler(timezone=timezone.utc)
        now = datetime.now(timezone.utc)

        # Polling data real-time berkala
        scheduler.add_job(
            _safe_job('BMKG_POLL', lambda: ETLService.run_bmkg('poll')),
            'interval', minutes=1, id='bmkg_poll', next_run_time=now, max_instances=1, coalesce=True,
        )
        scheduler.add_job(
            _safe_job('USGS_POLL', lambda: ETLService.run_usgs('poll')),
            'interval', minutes=5, id='usgs_poll', next_run_time=now + timedelta(seconds=5),
            max_instances=1, coalesce=True,
        )
        scheduler.add_job(
            _safe_job('GDACS_POLL', lambda: ETLService.run_gdacs('poll')),
            'interval', minutes=10, id='gdacs_poll', next_run_time=now + timedelta(seconds=8),
            max_instances=1, coalesce=True,
        )

        # Simulasi aliran periodik (replay) data historis 2 tahun jika dataset lokal tersedia
        replay_days = ExtractService.usgs_replay_days()
        day_iterator = iter(replay_days)

        def _replay_step():
            """Mempublish 1 hari data replay USGS berikutnya ke antrean extract."""
            day = next(day_iterator, None)
            if day:
                return ETLService.publish_extract_job('usgs', mode='replay', day=day)
            return 'replay_finished'

        if replay_days:
            scheduler.add_job(
                _safe_job('USGS_REPLAY', _replay_step),
                'interval', seconds=Config.REPLAY_INTERVAL_SECONDS,
                id='usgs_replay', max_instances=1, coalesce=True,
            )
            scheduler.add_job(
                _safe_job('GDACS_REPLAY', lambda: ETLService.run_gdacs('replay')),
                'date', run_date=now + timedelta(seconds=3), id='gdacs_replay',
            )
        scheduler.start()
    return app
