"""NLP: ekstraksi wilayah Indonesia, jarak/arah, laut/darat, MMI, potensi tsunami, kata kunci & TF-IDF."""
import json
import pathlib
import re
from Sastrawi.StopWordRemover.StopWordRemoverFactory import StopWordRemoverFactory
from sklearn.feature_extraction.text import TfidfVectorizer
import db

REGION_DATA_PATH = pathlib.Path(__file__).resolve().parent.parent / 'resources' / 'wilayah_indonesia.json'
ROMAN_NUMERALS = {
    'I': 1, 'II': 2, 'III': 3, 'IV': 4, 'V': 5, 'VI': 6,
    'VII': 7, 'VIII': 8, 'IX': 9, 'X': 10, 'XI': 11, 'XII': 12,
}
STOPWORDS = set(StopWordRemoverFactory().get_stop_words()) | {
    'km', 'pusat', 'gempa', 'berada', 'of', 'the', 'in', 'at', 'di', 'dan',
}


def _load_regencies():
    """Memuat daftar kabupaten/kota dari JSON dan mengurutkannya dari nama terpanjang agar cocok paling spesifik."""
    if not REGION_DATA_PATH.exists():
        return []
    regions = json.loads(REGION_DATA_PATH.read_text(encoding='utf-8'))
    return sorted(
        ((re.sub(r'^(KABUPATEN|KOTA)\s+', '', item['kabupaten'].upper()), item) for item in regions),
        key=lambda entry: -len(entry[0]),
    )


REGENCIES = _load_regencies()


def find_regency(text: str):
    """Mencocokkan nama kabupaten/kota dan provinsi Indonesia di dalam teks deskripsi lokasi gempa."""
    if not REGENCIES:
        reloaded = _load_regencies()
        if reloaded:
            REGENCIES.extend(reloaded)
    normalized = (text or '').upper().replace('-', ' ')
    for name, region_info in REGENCIES:
        if re.search(rf'\b{re.escape(name)}\b', normalized):
            return region_info
    return None


def extract_felt_reports(text: str) -> list:
    """Mengekstrak daftar wilayah dan rentang skala MMI dari teks Dirasakan BMKG (mis. 'III Padang, II-III Bukittinggi')."""
    results = []
    for part in re.split(r'\s*[,;]\s*', text or ''):
        match = re.match(r'\s*([IVX]+)(?:\s*-\s*([IVX]+))?\s+(.+)', part.strip())
        if match and match.group(1) in ROMAN_NUMERALS:
            results.append({
                'region': match.group(3).strip(),
                'mmi_min': ROMAN_NUMERALS[match.group(1)],
                'mmi_max': ROMAN_NUMERALS.get(match.group(2) or match.group(1)),
            })
    return results


def extract_tsunami_potential(text: str):
    """Mengklasifikasikan potensi tsunami berbasis aturan dari teks Potensi BMKG."""
    lowered = (text or '').lower()
    if 'tidak berpotensi tsunami' in lowered:
        return 'Tidak berpotensi tsunami'
    if 'berpotensi tsunami' in lowered:
        return 'Berpotensi tsunami'
    return None


def extract_keywords(text: str) -> list:
    """Membersihkan teks dan mengambil maksimal 10 kata kunci unik setelah menghapus stopword Sastrawi."""
    words = re.findall(r'[a-z]+', (text or '').lower())
    return list(dict.fromkeys(word for word in words if word not in STOPWORDS and len(word) > 2))[:10]


class NLPService:
    """Service tahap NLP untuk mengekstrak informasi terstruktur dari pesan teks text.*.desc."""

    @staticmethod
    def process(message: dict) -> list:
        """Menjalankan seluruh ekstraksi NLP berbasis aturan dan mengembalikan pesan clean.text.<source>."""
        text = message.get('wilayah') or message.get('place') or message.get('description') or ''
        regency_info = find_regency(text)
        distance_match = re.search(r'(\d+)\s*km\s+([A-Za-z-]+)', text)
        lowered = text.lower()
        sea_or_land = 'laut' if 'laut' in lowered else ('darat' if 'darat' in lowered else None)

        enriched = {
            'source': message['source'],
            'source_id': message['source_id'],
            'fetched_at': message.get('fetched_at'),
            'regency': regency_info['kabupaten'] if regency_info else None,
            'province': regency_info['provinsi'] if regency_info else None,
            'distance_km': int(distance_match.group(1)) if distance_match else None,
            'direction': distance_match.group(2).lower() if distance_match else None,
            'sea_or_land': sea_or_land,
            'tsunami_potential': extract_tsunami_potential(message.get('potensi')),
            'felt': extract_felt_reports(message.get('dirasakan')),
            'keywords': extract_keywords(text),
        }
        if message['source'] == 'gdacs':
            enriched['impact_class'] = {'Red': 'tinggi', 'Orange': 'sedang'}.get(
                message.get('alert_level'), 'rendah'
            )
        return [(f"clean.text.{message['source']}", enriched)]

    @staticmethod
    def tfidf_top_keywords(limit: int = 20) -> list:
        """Menghitung kata kunci lokasi paling khas dari seluruh kolom place di PostgreSQL memakai TF-IDF."""
        rows = db.run(
            "SELECT place FROM seismic_records WHERE place IS NOT NULL AND place <> '';",
            fetch='all',
        ) or []
        texts = [row[0] for row in rows]
        if not texts:
            return []
        vectorizer = TfidfVectorizer(stop_words=list(STOPWORDS))
        matrix = vectorizer.fit_transform(texts)
        scores = matrix.sum(axis=0).A1
        terms = vectorizer.get_feature_names_out()
        ranked = sorted(zip(terms, scores), key=lambda item: -item[1])[:limit]
        return [{'term': term, 'tfidf_score': round(float(score), 4)} for term, score in ranked]
