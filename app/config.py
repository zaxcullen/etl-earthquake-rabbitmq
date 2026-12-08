import os


class Config:
    """Konfigurasi terpusat untuk koneksi RabbitMQ, PostgreSQL, parameter pipeline, dan sumber data."""

    RABBITMQ_HOST = os.getenv('RABBITMQ_HOST', 'rabbitmq')
    RABBITMQ_PORT = int(os.getenv('RABBITMQ_PORT', 5672))
    RABBITMQ_WEB_PORT = int(os.getenv('RABBITMQ_WEB_PORT', 15672))
    RABBITMQ_USERNAME = os.getenv('RABBITMQ_USERNAME', 'admin')
    RABBITMQ_PASSWORD = os.getenv('RABBITMQ_PASSWORD', 'admin')

    # Topic exchange + Dead Letter Exchange (DLX) + queue per tahap pipeline ETL
    EXCHANGE_NAME = 'etl_topic_exchange'
    DLX_NAME = 'etl_dlx'
    DLQ_NAME = 'queue_dead_letter'
    QUEUES = {
        'extract_bmkg':  {'queue': 'queue_extract_bmkg',  'bindings': ['job.extract.bmkg']},
        'extract_usgs':  {'queue': 'queue_extract_usgs',  'bindings': ['job.extract.usgs']},
        'extract_gdacs': {'queue': 'queue_extract_gdacs', 'bindings': ['job.extract.gdacs']},
        'transform':     {'queue': 'queue_transform',     'bindings': ['raw.#']},
        'nlp':           {'queue': 'queue_nlp',           'bindings': ['text.#']},
        'match':         {'queue': 'queue_match',         'bindings': ['clean.seismic.*', 'clean.alert.*']},
        'load':          {'queue': 'queue_load',          'bindings': ['clean.#', 'matched.#']},
        'archive':       {'queue': 'queue_archive',       'bindings': ['raw.#']},
    }
    WORKER_ROLES = {
        'extract':   ['extract_bmkg', 'extract_usgs', 'extract_gdacs'],
        'transform': ['transform'],
        'nlp':       ['nlp'],
        'match':     ['match'],
        'load':      ['load'],
        'archive':   ['archive'],
    }

    PGSQL_HOST = os.getenv('PGSQL_HOST', 'postgres')
    PGSQL_PORT = int(os.getenv('PGSQL_PORT_INTERNAL', 5432))
    PGSQL_DATABASE = os.getenv('PGSQL_DATABASE', 'dwh')
    PGSQL_USERNAME = os.getenv('PGSQL_USERNAME', 'postgres')
    PGSQL_PASSWORD = os.getenv('PGSQL_PASSWORD', 'admin')

    TIMEZONE = 'UTC'
    POLL_MINUTES = int(os.getenv('POLL_MINUTES', 5))
    PREFETCH = int(os.getenv('PREFETCH', 10))
    REPLAY_INTERVAL_SECONDS = float(os.getenv('REPLAY_INTERVAL_SECONDS', 60))
    BENCHMARK = os.getenv('BENCHMARK', '0') == '1'
    RAW_DATA_DIR = os.getenv('RAW_DATA_DIR', '/app/raw_data')

    # Batasan wilayah Indonesia (lintang -11..6, bujur 95..141) & rentang historis 2 tahun
    BBOX = {'minlatitude': -11, 'maxlatitude': 6, 'minlongitude': 95, 'maxlongitude': 141}
    BMKG_FILES = ('autogempa.json', 'gempaterkini.json', 'gempadirasakan.json', 'gempadirasakan.xml')
    BMKG_BASE_URL = 'https://data.bmkg.go.id/DataMKG/TEWS/'
    USGS_URL = 'https://earthquake.usgs.gov/fdsnws/event/1/query'
    USGS_PARAMS = {
        'starttime': '2024-12-01',
        'endtime': '2026-11-30',
        **BBOX,
        'orderby': 'time-asc',
    }
    USGS_FORMATS = ('geojson', 'csv', 'quakeml')
    GDACS_RSS_URL = 'https://www.gdacs.org/xml/rss.xml'
    GDACS_FILTER_BBOX = os.getenv('GDACS_FILTER_BBOX', 'true').lower() == 'true'
