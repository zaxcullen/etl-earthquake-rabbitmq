"""Script untuk mengunduh dataset historis USGS (2 tahun), GDACS (2 tahun), BMKG snapshot, dan referensi wilayah Indonesia."""
import json
import os
import pathlib
from datetime import datetime, timezone
import cloudscraper
import pandas as pd
import requests

RAW_DIR = pathlib.Path(os.getenv('RAW_DATA_DIR', '/app/raw_data'))
RES_DIR = pathlib.Path(__file__).resolve().parent / 'resources'

USGS_BASE_URL = 'https://earthquake.usgs.gov/fdsnws/event/1/query'
USGS_AREA_PARAMS = {'minlatitude': -11, 'maxlatitude': 6, 'minlongitude': 95, 'maxlongitude': 141}
GDACS_SEARCH_URL = 'https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH'
REGION_API_BASE_URL = 'https://www.emsifa.com/api-wilayah-indonesia/api'
BMKG_URL_TEMPLATE = 'https://data.bmkg.go.id/DataMKG/TEWS/{feed_name}.{ext}'


def download_regions():
    """Mengunduh daftar 34 provinsi dan kabupaten/kota Indonesia ke resources/wilayah_indonesia.json untuk NLP."""
    output_path = RES_DIR / 'wilayah_indonesia.json'
    if output_path.exists() and output_path.stat().st_size > 1000:
        print(f"[SKIP] {output_path} already exists")
        return
    RES_DIR.mkdir(parents=True, exist_ok=True)
    provinces = requests.get(f'{REGION_API_BASE_URL}/provinces.json', timeout=30).json()
    regions = []
    for province in provinces:
        regencies = requests.get(f"{REGION_API_BASE_URL}/regencies/{province['id']}.json", timeout=30).json()
        for regency in regencies:
            regions.append({'provinsi': province['name'], 'kabupaten': regency['name']})
    output_path.write_text(json.dumps(regions, indent=1), encoding='utf-8')
    print(f"[OK] Saved {len(regions)} regencies to {output_path}")


def download_usgs():
    """Mengunduh katalog gempa USGS Indonesia rentang 2024-12-01 s.d. 2026-11-30 dalam 3 format (CSV, GeoJSON, XML)."""
    output_dir = RAW_DIR / 'usgs'
    output_dir.mkdir(parents=True, exist_ok=True)
    months = pd.date_range('2024-12-01', '2026-12-01', freq='MS')
    for start_date, end_date in zip(months[:-1], months[1:]):
        for fmt in ('csv', 'geojson', 'xml'):
            target_path = output_dir / f"usgs_{start_date:%Y-%m}.{fmt}"
            if target_path.exists() and target_path.stat().st_size > 0:
                continue
            response = requests.get(
                USGS_BASE_URL,
                params={
                    **USGS_AREA_PARAMS,
                    'starttime': str(start_date.date()),
                    'endtime': str(end_date.date()),
                    'orderby': 'time-asc',
                    'format': fmt,
                },
                timeout=120,
            )
            response.raise_for_status()
            target_path.write_bytes(response.content)
            print(f"[OK] {target_path.name} ({len(response.content)} bytes)")


def download_gdacs():
    """Mengunduh data historis kejadian gempa (EQ) GDACS rentang 2024-12-01 s.d. 2026-11-30 sebagai GeoJSON."""
    output_dir = RAW_DIR / 'gdacs'
    output_dir.mkdir(parents=True, exist_ok=True)
    target_path = output_dir / 'gdacs_eq_2th.geojson'
    if target_path.exists() and target_path.stat().st_size > 100:
        print(f"[SKIP] {target_path} already exists")
        return
    response = requests.get(
        GDACS_SEARCH_URL,
        params={'eventlist': 'EQ', 'fromDate': '2024-12-01', 'toDate': '2026-11-30'},
        timeout=60,
    )
    response.raise_for_status()
    target_path.write_bytes(response.content)
    print(f"[OK] {target_path.name} ({len(response.content)} bytes)")


def download_bmkg():
    """Mengunduh snapshot terbaru feed BMKG (autogempa, gempaterkini, gempadirasakan) dalam format JSON dan XML."""
    output_dir = RAW_DIR / 'bmkg'
    output_dir.mkdir(parents=True, exist_ok=True)
    scraper = cloudscraper.create_scraper(browser={'browser': 'chrome', 'platform': 'windows', 'mobile': False})
    timestamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')
    for feed_name in ('autogempa', 'gempaterkini', 'gempadirasakan'):
        for ext in ('json', 'xml'):
            try:
                response = scraper.get(BMKG_URL_TEMPLATE.format(feed_name=feed_name, ext=ext), timeout=30)
                response.raise_for_status()
                target_path = output_dir / f'{feed_name}_{timestamp}.{ext}'
                target_path.write_bytes(response.content)
                print(f"[OK] {target_path.name} ({len(response.content)} bytes)")
            except Exception as error:
                print(f"[WARN] BMKG {feed_name}.{ext}: {error}")


if __name__ == '__main__':
    download_regions()
    download_gdacs()
    download_bmkg()
    download_usgs()
    print("[DONE] All datasets ready.")
