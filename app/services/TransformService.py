"""TRANSFORM: standarisasi multi-format (JSON, GeoJSON, CSV, QuakeML/XML, RSS) ke UTC serta menghasilkan pesan teks NLP."""
import io
import json
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import feedparser
import pandas as pd
from config import Config

QUAKEML_CATALOG_NS = '{http://anss.org/xmlns/catalog/0.1}'
TSUNAMI_YES, TSUNAMI_NO = 'Berpotensi tsunami', 'Tidak berpotensi tsunami'


def _to_utc_iso(value) -> str:
    """Mengonversi berbagai format waktu (ISO string, RFC 2822 RSS, atau datetime) ke string UTC ISO 8601."""
    if isinstance(value, datetime):
        dt_obj = value
    else:
        raw_str = str(value).strip().replace('Z', '+00:00')
        try:
            dt_obj = datetime.fromisoformat(raw_str)
        except ValueError:
            dt_obj = parsedate_to_datetime(raw_str)
    dt_obj = dt_obj.replace(tzinfo=timezone.utc) if dt_obj.tzinfo is None else dt_obj.astimezone(timezone.utc)
    return dt_obj.isoformat()


def _to_float(value):
    """Mengonversi nilai angka secara aman ke float atau mengembalikan None jika kosong/NaN."""
    if value is None or pd.isna(value) or value == '':
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _parse_bmkg_coord(text: str) -> float:
    """Mengubah koordinat teks BMKG (mis. '8.07 LS', '120.67 BT') menjadi float bertanda (+/-)."""
    parts = text.strip().split()
    numeric_val = float(parts[0])
    direction = parts[1].upper() if len(parts) > 1 else ''
    return -numeric_val if direction in ('LS', 'BB') else numeric_val


def _in_indonesia_bbox(latitude: float, longitude: float) -> bool:
    """Memeriksa apakah koordinat berada di dalam batas wilayah Indonesia (-11..6 lintang, 95..141 bujur)."""
    bbox = Config.BBOX
    return bbox['minlatitude'] <= latitude <= bbox['maxlatitude'] and bbox['minlongitude'] <= longitude <= bbox['maxlongitude']


def _build_seismic_record(source, source_id, time_val, lat, lon, depth, mag, mag_type, place, tsunami=None):
    """Membentuk dictionary record seismik terstandarisasi sesuai kontrak data."""
    return {
        'source': source,
        'source_id': str(source_id),
        'event_time': _to_utc_iso(time_val),
        'latitude': _to_float(lat),
        'longitude': _to_float(lon),
        'depth_km': _to_float(depth),
        'magnitude': _to_float(mag),
        'mag_type': mag_type or None,
        'place': (place or '').strip() or None,
        'tsunami_potential': tsunami,
    }


def _parse_usgs_csv(payload: str):
    """Mem-parse payload CSV USGS menjadi pasangan (record seismik, teks deskripsi NLP)."""
    df = pd.read_csv(io.StringIO(payload))
    for _, row in df.iterrows():
        yield (
            _build_seismic_record('usgs', row['id'], row['time'], row['latitude'], row['longitude'],
                                  row['depth'], row['mag'], row.get('magType'), row.get('place')),
            {'place': '' if pd.isna(row.get('place')) else str(row.get('place'))},
        )


def _parse_usgs_geojson(payload: str):
    """Mem-parse payload GeoJSON USGS (waktu epoch ms -> UTC) menjadi record seismik dan teks NLP."""
    for feature in json.loads(payload).get('features', []):
        props = feature['properties']
        lon, lat, depth = feature['geometry']['coordinates'][:3]
        event_dt = datetime.fromtimestamp(props['time'] / 1000, tz=timezone.utc)
        tsunami = TSUNAMI_YES if props.get('tsunami') else TSUNAMI_NO
        yield (
            _build_seismic_record('usgs', feature['id'], event_dt, lat, lon, depth,
                                  props.get('mag'), props.get('magType'), props.get('place'), tsunami),
            {'place': props.get('place') or ''},
        )


def _parse_usgs_quakeml(payload: str):
    """Mem-parse payload QuakeML XML USGS (kedalaman meter -> km) menjadi record seismik dan teks NLP."""
    for event_el in ET.fromstring(payload).iter('{*}event'):
        source_id = (event_el.get(QUAKEML_CATALOG_NS + 'eventsource') or '') + (event_el.get(QUAKEML_CATALOG_NS + 'eventid') or '')
        if not source_id:
            match = re.search(r'eventid=([^&]+)', event_el.get('publicID', ''))
            source_id = match.group(1) if match else event_el.get('publicID', '')
        origin_el, mag_el = event_el.find('{*}origin'), event_el.find('{*}magnitude')
        if origin_el is None or mag_el is None:
            continue
        place = event_el.findtext('{*}description/{*}text') or ''
        depth_meters = _to_float(origin_el.findtext('{*}depth/{*}value'))
        yield (
            _build_seismic_record(
                'usgs', source_id,
                origin_el.findtext('{*}time/{*}value'),
                origin_el.findtext('{*}latitude/{*}value'),
                origin_el.findtext('{*}longitude/{*}value'),
                depth_meters / 1000 if depth_meters is not None else None,
                mag_el.findtext('{*}mag/{*}value'),
                mag_el.findtext('{*}type'),
                place,
            ),
            {'place': place},
        )


def _normalize_bmkg_rows(records: list):
    """Menstandarisasi list record BMKG (hasil JSON atau XML) menjadi record seismik dan payload teks NLP."""
    for item in records:
        dt_iso = _to_utc_iso(item['DateTime'])
        if 'Lintang' in item and 'Bujur' in item:
            lat, lon = _parse_bmkg_coord(item['Lintang']), _parse_bmkg_coord(item['Bujur'])
        else:
            lat, lon = (float(coord) for coord in item['Coordinates'].split(','))
        depth_match = re.search(r'[\d.]+', item.get('Kedalaman', ''))
        depth_km = float(depth_match.group()) if depth_match else None
        yield (
            _build_seismic_record('bmkg', dt_iso, dt_iso, lat, lon, depth_km, item.get('Magnitude'), 'M', item.get('Wilayah')),
            {
                'wilayah': item.get('Wilayah', ''),
                'dirasakan': item.get('Dirasakan', ''),
                'potensi': item.get('Potensi', ''),
            },
        )


def _parse_bmkg_json(payload: str):
    """Mem-parse payload JSON BMKG (1 objek autogempa atau list gempaterkini/gempadirasakan)."""
    data = json.loads(payload).get('Infogempa', {}).get('gempa', [])
    return _normalize_bmkg_rows(data if isinstance(data, list) else [data])


def _parse_bmkg_xml(payload: str):
    """Mem-parse payload XML BMKG menjadi daftar dict lalu menstandarisasinya."""
    records = [{child.tag: (child.text or '').strip() for child in item} for item in ET.fromstring(payload).iter('gempa')]
    return _normalize_bmkg_rows(records)


def _parse_gdacs_geojson(payload: str) -> list:
    """Mem-parse GeoJSON GDACS, menyaring kejadian gempa (EQ) di wilayah Indonesia."""
    alerts = []
    for feature in json.loads(payload).get('features', []):
        props = feature.get('properties', {})
        if props.get('eventtype', 'EQ') != 'EQ':
            continue
        coords = feature.get('geometry', {}).get('coordinates', [])
        if len(coords) < 2:
            continue
        lon, lat = float(coords[0]), float(coords[1])
        if Config.GDACS_FILTER_BBOX and not _in_indonesia_bbox(lat, lon):
            continue
        severity_data = props.get('severitydata', {})
        magnitude = _to_float(severity_data.get('severity')) if isinstance(severity_data, dict) else _to_float(severity_data)
        alerts.append({
            'source': 'gdacs',
            'source_id': f"EQ{props['eventid']}",
            'gdacs_id': f"EQ{props['eventid']}",
            'event_time': _to_utc_iso(props['fromdate']),
            'latitude': lat,
            'longitude': lon,
            'magnitude': magnitude,
            'alert_level': props.get('alertlevel'),
            'description': props.get('description') or props.get('htmldescription') or props.get('name') or '',
        })
    return alerts


def _parse_gdacs_rss(payload: str) -> list:
    """Mem-parse RSS XML GDACS dengan feedparser, menyaring gempa (EQ) dalam bounding box Indonesia."""
    alerts = []
    for entry in feedparser.parse(payload).entries:
        if entry.get('gdacs_eventtype') != 'EQ':
            continue
        lat = _to_float(entry.get('geo_lat'))
        lon = _to_float(entry.get('geo_long'))
        if lat is None or lon is None:
            point_parts = (entry.get('georss_point') or '').split()
            if len(point_parts) == 2:
                lat, lon = _to_float(point_parts[0]), _to_float(point_parts[1])
        if lat is None or lon is None:
            continue
        if Config.GDACS_FILTER_BBOX and not _in_indonesia_bbox(lat, lon):
            continue
        description = f"{entry.get('title', '')}. {entry.get('summary', '')}".strip()
        mag_match = re.search(r'Magnitude\s*([\d.]+)\s*M', description, re.IGNORECASE)
        magnitude = _to_float(mag_match.group(1)) if mag_match else None
        gdacs_id = f"EQ{entry.get('gdacs_eventid')}"
        alerts.append({
            'source': 'gdacs',
            'source_id': gdacs_id,
            'gdacs_id': gdacs_id,
            'event_time': _to_utc_iso(entry.get('gdacs_fromdate') or entry.get('published')),
            'latitude': lat,
            'longitude': lon,
            'magnitude': magnitude,
            'alert_level': entry.get('gdacs_alertlevel'),
            'description': description,
        })
    return alerts


SEISMIC_PARSERS = {
    ('usgs', 'csv'): _parse_usgs_csv,
    ('usgs', 'geojson'): _parse_usgs_geojson,
    ('usgs', 'xml'): _parse_usgs_quakeml,
    ('usgs', 'quakeml'): _parse_usgs_quakeml,
    ('bmkg', 'json'): _parse_bmkg_json,
    ('bmkg', 'xml'): _parse_bmkg_xml,
}


class TransformService:
    """Service tahap Transform untuk mengonversi pesan raw.* menjadi pesan clean.* dan text.*.desc."""

    @staticmethod
    def transform(message: dict) -> list:
        """Memilih parser sesuai source & format, menjaga fetched_at, lalu mengembalikan pesan output."""
        source = message['source'].lower()
        fmt = message['format'].lower()
        fetched_at = message.get('fetched_at')
        outgoing = []

        if (source, fmt) in SEISMIC_PARSERS:
            for record, text_fields in SEISMIC_PARSERS[(source, fmt)](message['payload']):
                record['fetched_at'] = fetched_at
                outgoing.append((f"clean.seismic.{record['source']}", record))
                outgoing.append((f"text.{record['source']}.desc", {
                    'source': record['source'],
                    'source_id': record['source_id'],
                    'fetched_at': fetched_at,
                    **text_fields,
                }))
            return outgoing

        if source == 'gdacs':
            alerts = _parse_gdacs_geojson(message['payload']) if fmt == 'geojson' else _parse_gdacs_rss(message['payload'])
            for alert in alerts:
                alert['fetched_at'] = fetched_at
                outgoing.append(('clean.alert.gdacs', alert))
                outgoing.append(('text.gdacs.desc', {
                    'source': 'gdacs',
                    'source_id': alert['gdacs_id'],
                    'fetched_at': fetched_at,
                    'description': alert['description'],
                    'alert_level': alert.get('alert_level'),
                }))
            return outgoing

        raise ValueError(f"No transformer for {(source, fmt)}")
