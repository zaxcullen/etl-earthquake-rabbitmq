"""FEEDER: menyimpan pesan clean.*/matched.event ke tabel terpadu dan pesan raw.* ke raw_archive."""
from models.Alert import Alert
from models.EarthQuake import EarthQuake
from models.Event import Event
from models.RawArchive import RawArchive


class FeederService:
    """Service tahap Load untuk mengarahkan tiap jenis pesan ke tabel PostgreSQL yang sesuai."""

    @staticmethod
    def load(message: dict) -> str:
        """Menyimpan pesan clean.seismic.*, clean.alert.*, clean.text.*, atau matched.event ke PostgreSQL."""
        if 'event_id' in message:
            Event.upsert_matched(message)
            return f"EVENT {message['event_id']} (n_sources={message['n_sources']})"
        if 'gdacs_id' in message:
            Alert.upsert_alert(message)
            return f"ALERT {message['gdacs_id']} ({message.get('alert_level')})"
        if 'keywords' in message and message.get('source') == 'gdacs':
            Alert.upsert_nlp(message)
            return f"NLP-ALERT {message['source_id']}"
        if 'keywords' in message:
            EarthQuake.upsert_nlp(message)
            return f"NLP {message['source']}:{message['source_id']} (felt={len(message.get('felt', []))})"
        inserted = EarthQuake.upsert_seismic(message)
        return f"SEISMIC {'NEW' if inserted else 'UPD'} {message['source']}:{message['source_id']}"

    @staticmethod
    def archive(message: dict) -> str:
        """Mengarsipkan payload mentah apa adanya (raw.*) ke tabel raw_archive."""
        RawArchive.upsert(message)
        return f"ARCHIVE {message['msg_id']}"
