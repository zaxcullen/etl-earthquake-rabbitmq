import threading
import psycopg2
from config import Config

_local = threading.local()


def _get_connection():
    """Mengambil koneksi PostgreSQL per-thread (membuat ulang jika belum ada atau sudah tertutup)."""
    connection = getattr(_local, 'conn', None)
    if connection is None or connection.closed:
        connection = psycopg2.connect(
            host=Config.PGSQL_HOST,
            port=Config.PGSQL_PORT,
            database=Config.PGSQL_DATABASE,
            user=Config.PGSQL_USERNAME,
            password=Config.PGSQL_PASSWORD,
        )
        _local.conn = connection
    return connection


def run(query, params=None, fetch=None):
    """Menjalankan query SQL pada koneksi per-thread dengan auto-reconnect 1x dan commit/rollback otomatis."""
    for attempt in (1, 2):
        try:
            connection = _get_connection()
            with connection.cursor() as cursor:
                cursor.execute(query, params)
                result = cursor.fetchone() if fetch == 'one' else cursor.fetchall() if fetch == 'all' else None
            connection.commit()
            return result
        except (psycopg2.OperationalError, psycopg2.InterfaceError):
            _local.conn = None
            if attempt == 2:
                raise
        except Exception:
            _get_connection().rollback()
            raise
