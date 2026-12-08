"""ETLService: orkestrator untuk memicu job extract, dry-run preview, dan dispatch tugas worker."""
from datetime import datetime, timezone
from services.ExtractService import ExtractService
from services.FeederService import FeederService
from services.MatchService import MatchService
from services.NLPService import NLPService
from services.RabbitMQService import RabbitMQService
from services.TransformService import TransformService


class ETLService:
    """Facade penghubung antara Flask API/scheduler dengan seluruh service tahap pipeline."""

    @staticmethod
    def publish_extract_job(source: str, mode: str = 'poll', **extra) -> int:
        """Mengirim 1 pesan job extract ke topic exchange RabbitMQ untuk diproses worker_extract."""
        payload = {
            'source': source.lower(),
            'mode': mode,
            'scheduled_at': datetime.now(timezone.utc).isoformat(),
            **extra,
        }
        RabbitMQService.publish_batch(f"job.extract.{source.lower()}", [payload])
        return 1

    @classmethod
    def run_bmkg(cls, mode: str = 'poll') -> int:
        """Memicu job extract sumber BMKG."""
        return cls.publish_extract_job('bmkg', mode=mode)

    @classmethod
    def run_gdacs(cls, mode: str = 'poll') -> int:
        """Memicu job extract sumber GDACS."""
        return cls.publish_extract_job('gdacs', mode=mode)

    @classmethod
    def run_usgs(cls, mode: str = 'poll') -> int:
        """Memicu job extract USGS (jika mode=replay, mempublish seluruh hari historis ke antrean)."""
        if mode == 'replay':
            days = ExtractService.usgs_replay_days()
            if not days:
                return cls.publish_extract_job('usgs', mode='api_full', format='geojson')
            RabbitMQService.publish_messages([
                (
                    'job.extract.usgs',
                    {'source': 'usgs', 'mode': 'replay', 'day': day,
                     'scheduled_at': datetime.now(timezone.utc).isoformat()},
                )
                for day in days
            ])
            return len(days)
        return cls.publish_extract_job('usgs', mode=mode)

    @staticmethod
    def preview(source: str, mode: str = 'poll', limit: int = 20) -> list:
        """Menjalankan dry-run extract + transform langsung di memori tanpa menulis ke DB atau broker."""
        source_key = source.lower()
        if source_key == 'usgs' and mode == 'replay':
            days = ExtractService.usgs_replay_days()
            raw_messages = ExtractService.usgs_replay_day(days[-1]) if days else ExtractService.usgs_api_onetime('geojson')
        elif source_key == 'usgs':
            raw_messages = ExtractService.usgs_api_onetime('geojson')
        elif source_key == 'bmkg':
            raw_messages = ExtractService.bmkg_poll()
        elif source_key == 'gdacs':
            raw_messages = ExtractService.gdacs_replay() if mode == 'replay' else ExtractService.gdacs_poll()
        else:
            raise ValueError("source must be bmkg | usgs | gdacs")

        results = []
        for _, raw_msg in raw_messages:
            for routing_key, clean_msg in TransformService.transform(raw_msg):
                if routing_key.startswith('clean.'):
                    results.append(clean_msg)
                    if len(results) >= limit:
                        return results
        return results

    @staticmethod
    def handle_worker_message(role: str, message: dict):
        """Mengarahkan pesan masuk ke service yang sesuai dengan role worker dan mengembalikan pesan lanjutan."""
        if role == 'extract':
            outgoing = ExtractService.handle_job(message)
            return outgoing, f"EXTRACT {message.get('source')}:{message.get('mode')} -> {len(outgoing)} raw"
        if role == 'transform':
            outgoing = TransformService.transform(message)
            return outgoing, f"TRANSFORM {message.get('source')}:{message.get('format')} -> {len(outgoing)} clean/text"
        if role == 'nlp':
            outgoing = NLPService.process(message)
            return outgoing, f"NLP {message.get('source')}:{message.get('source_id')}"
        if role == 'match':
            outgoing = MatchService.match(message)
            return outgoing, f"MATCH {message.get('source')}:{message.get('source_id')} -> {len(outgoing)} event"
        if role == 'load':
            return [], FeederService.load(message)
        if role == 'archive':
            return [], FeederService.archive(message)
        raise ValueError(f"Unknown worker role: {role}")
