"""ENTITY MATCHING: mencocokkan kejadian gempa yang sama lintas sumber (BMKG, USGS, GDACS)."""
import datetime as dt
import math
import threading
import uuid
import db


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Menghitung jarak permukaan bumi (km) antara dua titik koordinat memakai rumus Haversine."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    a_term = (
        math.sin((phi2 - phi1) / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371 * math.asin(math.sqrt(min(1.0, a_term)))


def _parse_event_time(record: dict) -> dt.datetime:
    """Mengonversi field event_time string ISO 8601 menjadi objek datetime timezone-aware."""
    return dt.datetime.fromisoformat(str(record['event_time']).replace('Z', '+00:00'))


class MatchService:
    """Service entity matching untuk menautkan record gempa dari sumber berbeda menjadi 1 event kanonik."""

    _lock = threading.Lock()
    _records = []
    _event_of = {}
    _members = {}

    @classmethod
    def reset(cls):
        """Mengosongkan cache memori entity matching (dipakai sebelum benchmark dimulai)."""
        with cls._lock:
            cls._records.clear()
            cls._event_of.clear()
            cls._members.clear()

    @classmethod
    def match(cls, record: dict) -> list:
        """Mencocokkan record masuk terhadap kandidat dari sumber lain (dt <= 60s, jarak <= 100km, dM <= 0.5)."""
        source = record.get('source', 'gdacs')
        source_id = record.get('source_id') or record.get('gdacs_id')
        if not source_id or record.get('magnitude') is None or record.get('event_time') is None:
            return []
        if record.get('latitude') is None or record.get('longitude') is None:
            return []

        key = (source, str(source_id))
        with cls._lock:
            if key in cls._event_of:
                # Sinkronisasi otomatis jika tabel DB baru saja di-truncate saat benchmark
                exists = db.run(
                    "SELECT 1 FROM event_links WHERE source=%s AND source_id=%s LIMIT 1;",
                    key, fetch='one',
                )
                if exists:
                    return []
                cls._records.clear()
                cls._event_of.clear()
                cls._members.clear()

            record_time = _parse_event_time(record)
            best_match, best_score = None, 0.0
            for candidate in cls._records:
                if candidate['source'] == source:
                    continue
                time_diff_sec = abs((_parse_event_time(candidate) - record_time).total_seconds())
                if time_diff_sec > 60:
                    continue
                distance_km = _haversine_km(
                    record['latitude'], record['longitude'],
                    candidate['latitude'], candidate['longitude'],
                )
                mag_diff = round(abs(record['magnitude'] - candidate['magnitude']), 4)
                if distance_km > 100 or mag_diff > 0.5:
                    continue
                score = 1 - (time_diff_sec / 60 + distance_km / 100 + mag_diff / 0.5) / 3
                if score > best_score:
                    best_match, best_score = candidate, score

            normalized_rec = {**record, 'source': source, 'source_id': str(source_id)}
            cls._records.append(normalized_rec)
            event_id = (
                cls._event_of[(best_match['source'], best_match['source_id'])]
                if best_match else str(uuid.uuid4())
            )
            cls._event_of[key] = event_id
            cls._members.setdefault(event_id, []).append({
                **normalized_rec,
                'match_score': round(best_score, 3) if best_match else 1.0,
            })

            members = cls._members[event_id]
            # Prioritaskan parameter USGS lalu BMKG sebagai nilai acuan kanonik event
            canonical = next(
                (item for item in members if item['source'] == 'usgs'),
                next((item for item in members if item['source'] == 'bmkg'), members[0]),
            )
            return [('matched.event', {
                'event_id': event_id,
                'event_time': canonical['event_time'],
                'latitude': canonical['latitude'],
                'longitude': canonical['longitude'],
                'magnitude': canonical['magnitude'],
                'n_sources': len({item['source'] for item in members}),
                'fetched_at': record.get('fetched_at'),
                'links': [
                    {'source': item['source'], 'source_id': item['source_id'], 'match_score': item['match_score']}
                    for item in members
                ],
            })]
