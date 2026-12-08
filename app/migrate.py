"""Script utilitas untuk menjalankan migrasi seluruh tabel PostgreSQL secara manual."""
from models.Alert import Alert
from models.EarthQuake import EarthQuake
from models.Event import Event
from models.RawArchive import RawArchive


def run_all_migrations():
    """Menjalankan DDL pembuatan tabel dan indeks untuk keenam tabel pipeline."""
    RawArchive.run_migration()
    EarthQuake.run_migration()
    Alert.run_migration()
    Event.run_migration()


if __name__ == '__main__':
    run_all_migrations()
