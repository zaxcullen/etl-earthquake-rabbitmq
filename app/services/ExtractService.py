"""EXTRACT: mengambil data mentah (polling API atau replay historis) dan menghasilkan pesan raw.*."""
import datetime as dt
import glob
import json
import pathlib
import cloudscraper
import pandas as pd
import requests
from config import Config

USER_AGENT = {'User-Agent': 'Mozilla/5.0 (ETL-Gempa-Academic)'}


def _now_utc() -> str:
    """Mengembalikan timestamp UTC saat ini dalam format ISO 8601 untuk kolom fetched_at."""
    return dt.datetime.now(dt.timezone.utc).isoformat()


def _geojson_date(feature: dict) -> str:
    """Mengambil tanggal UTC (YYYY-MM-DD) dari properti waktu milidetik pada feature GeoJSON USGS."""
    timestamp = dt.datetime.fromtimestamp(feature['properties']['time'] / 1000, dt.timezone.utc)
    return timestamp.strftime('%Y-%m-%d')


class ExtractService:
    """Service tahap Extract untuk mengambil payload mentah BMKG, USGS, dan GDACS."""

    _usgs_cache = None

    @classmethod
    def _load_usgs_replay(cls):
        """Memuat dan men-cache seluruh file CSV dan GeoJSON historis USGS dari folder raw_data/usgs."""
        if cls._usgs_cache is not None:
            return cls._usgs_cache
        raw_dir = pathlib.Path(Config.RAW_DATA_DIR) / 'usgs'
        csv_files = sorted(glob.glob(str(raw_dir / '*.csv')))
        geo_files = sorted(glob.glob(str(raw_dir / '*.geojson')))
        if not csv_files and not geo_files:
            return None
        csv_all = pd.concat((pd.read_csv(f) for f in csv_files), ignore_index=True) if csv_files else pd.DataFrame()
        geo_all = []
        for file_path in geo_files:
            with open(file_path, 'r', encoding='utf-8') as fp:
                geo_all.extend(json.load(fp).get('features', []))
        days = sorted(csv_all['time'].astype(str).str[:10].unique()) if not csv_all.empty else []
        cls._usgs_cache = (csv_all, geo_all, days)
        return cls._usgs_cache

    @classmethod
    def usgs_replay_days(cls) -> list:
        """Mengembalikan daftar tanggal unik (YYYY-MM-DD) dari dataset historis USGS."""
        loaded = cls._load_usgs_replay()
        return loaded[2] if loaded else []

    @classmethod
    def bmkg_poll(cls) -> list:
        """Mengambil feed BMKG terbaru (autogempa, gempaterkini, gempadirasakan) dalam format JSON & XML."""
        scraper = cloudscraper.create_scraper(
            browser={'browser': 'chrome', 'platform': 'windows', 'mobile': False}
        )
        results = []
        for filename in Config.BMKG_FILES:
            try:
                response = scraper.get(f"{Config.BMKG_BASE_URL}{filename}", timeout=30)
                response.raise_for_status()
                feed_name, fmt = filename.split('.')
                timestamp = _now_utc()
                results.append((f"raw.bmkg.{fmt}", {
                    'msg_id': f"bmkg-{feed_name}-{timestamp}",
                    'source': 'bmkg',
                    'format': fmt,
                    'mode': 'poll',
                    'fetched_at': timestamp,
                    'payload': response.text,
                }))
            except Exception as error:
                print(f"[EXTRACT BMKG WARN] {filename}: {error}")
        return results

    @classmethod
    def usgs_poll(cls) -> list:
        """Mengambil gempa USGS 1 jam terakhir di wilayah Indonesia dalam format QuakeML XML."""
        start_time = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1)).strftime('%Y-%m-%dT%H:%M:%S')
        response = requests.get(
            Config.USGS_URL,
            params={**Config.BBOX, 'format': 'xml', 'starttime': start_time},
            headers=USER_AGENT,
            timeout=60,
        )
        if response.status_code == 204:
            return []
        response.raise_for_status()
        timestamp = _now_utc()
        return [('raw.usgs.xml', {
            'msg_id': f"usgs-poll-{timestamp}-xml",
            'source': 'usgs',
            'format': 'xml',
            'mode': 'poll',
            'fetched_at': timestamp,
            'payload': response.text,
        })]

    @classmethod
    def usgs_replay_day(cls, day: str) -> list:
        """Memutar ulang 1 hari data historis USGS: hari ganjil dikirim sebagai CSV, hari genap sebagai GeoJSON."""
        loaded = cls._load_usgs_replay()
        if not loaded:
            return []
        csv_all, geo_all, _ = loaded
        timestamp = _now_utc()
        if pd.Timestamp(day).dayofyear % 2 == 1 and not csv_all.empty:
            rows = csv_all[csv_all['time'].astype(str).str.startswith(day)]
            if rows.empty:
                return []
            return [('raw.usgs.csv', {
                'msg_id': f"usgs-replay-{day}-csv",
                'source': 'usgs',
                'format': 'csv',
                'mode': 'replay',
                'fetched_at': timestamp,
                'payload': rows.to_csv(index=False),
            })]
        features = [ft for ft in geo_all if _geojson_date(ft) == day]
        if not features:
            return []
        return [('raw.usgs.geojson', {
            'msg_id': f"usgs-replay-{day}-geojson",
            'source': 'usgs',
            'format': 'geojson',
            'mode': 'replay',
            'fetched_at': timestamp,
            'payload': json.dumps({'type': 'FeatureCollection', 'features': features}),
        })]

    @classmethod
    def usgs_api_onetime(cls, fmt: str = 'geojson') -> list:
        """Fallback live API untuk menarik rentang Config.USGS_PARAMS jika file replay lokal belum tersedia."""
        api_fmt = 'xml' if fmt == 'quakeml' else fmt
        response = requests.get(
            Config.USGS_URL,
            params={**Config.USGS_PARAMS, 'format': api_fmt},
            headers=USER_AGENT,
            timeout=180,
        )
        if response.status_code == 204:
            return []
        response.raise_for_status()
        timestamp = _now_utc()
        out_fmt = 'xml' if fmt == 'quakeml' else fmt
        return [(f"raw.usgs.{out_fmt}", {
            'msg_id': f"usgs-api-{timestamp}-{out_fmt}",
            'source': 'usgs',
            'format': out_fmt,
            'mode': 'poll',
            'fetched_at': timestamp,
            'payload': response.text,
        })]

    @classmethod
    def gdacs_poll(cls) -> list:
        """Mengambil feed RSS XML terkini dari GDACS secara utuh untuk diarsipkan dan difilter di Transform."""
        response = requests.get(Config.GDACS_RSS_URL, headers=USER_AGENT, timeout=60)
        response.raise_for_status()
        timestamp = _now_utc()
        return [('raw.gdacs.rss', {
            'msg_id': f"gdacs-poll-{timestamp}",
            'source': 'gdacs',
            'format': 'rss',
            'mode': 'poll',
            'fetched_at': timestamp,
            'payload': response.text,
        })]

    @classmethod
    def gdacs_replay(cls) -> list:
        """Membaca data historis 2 tahun GDACS (GeoJSON) dari folder raw_data/gdacs untuk mode replay."""
        path = pathlib.Path(Config.RAW_DATA_DIR) / 'gdacs' / 'gdacs_eq_2th.geojson'
        if not path.exists():
            return []
        timestamp = _now_utc()
        return [('raw.gdacs.geojson', {
            'msg_id': f"gdacs-replay-{timestamp}",
            'source': 'gdacs',
            'format': 'geojson',
            'mode': 'replay',
            'fetched_at': timestamp,
            'payload': path.read_text(encoding='utf-8'),
        })]

    @classmethod
    def handle_job(cls, job: dict) -> list:
        """Memilih metode extract yang sesuai berdasarkan source dan mode dari pesan job.extract.*."""
        source = job.get('source', '').lower()
        mode = job.get('mode', 'poll').lower()
        if source == 'bmkg':
            return cls.bmkg_poll()
        if source == 'usgs':
            if mode == 'replay':
                return cls.usgs_replay_day(job['day'])
            if mode == 'api_full':
                return cls.usgs_api_onetime(job.get('format', 'geojson'))
            return cls.usgs_poll()
        if source == 'gdacs':
            return cls.gdacs_replay() if mode == 'replay' else cls.gdacs_poll()
        raise ValueError(f"Unknown extract job source: {source}")
