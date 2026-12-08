# QuakeSync — Pipeline ETL Gempa Terpadu Berbasis RabbitMQ

Pipeline **Extract–Transform–Load (ETL)** berbasis **Docker Compose**, **Python**, **RabbitMQ (Topic Exchange)**, dan **PostgreSQL** untuk mengagregasi, menstandarisasi, memperkaya (NLP), dan mencocokkan (*entity matching*) data gempa wilayah Indonesia dari tiga sumber: **BMKG**, **USGS**, dan **GDACS**.

---

## Arsitektur Sistem

Seluruh komponen berjalan sebagai kontainer Docker dan berkomunikasi secara asinkron melalui **RabbitMQ (`etl_topic_exchange`)**:

```mermaid
flowchart LR
    S["Scheduler & Flask API<br/>(etl_flask_api)"] -->|"job.extract.*"| QE["queue_extract_*"]
    QE --> WE["worker_extract<br/>(poll & replay)"]
    WE -->|"raw.*"| QA["queue_archive"]
    WE -->|"raw.*"| QT["queue_transform"]
    QA --> WA["worker_archive"] --> DB1[("raw_archive")]
    QT --> WT["worker_transform<br/>(JSON/GeoJSON/CSV/XML/RSS)"]
    WT -->|"text.*.desc"| QN["queue_nlp"]
    WT -->|"clean.seismic.* / clean.alert.*"| QM["queue_match"]
    WT -->|"clean.*"| QL["queue_load"]
    QN --> WN["worker_nlp"] -->|"clean.text.*"| QL
    QM --> WM["worker_match"] -->|"matched.event"| QL
    QL --> WL["worker_load"] --> DB2[("seismic_records, felt_reports,<br/>alerts, events, event_links")]
```

### Batasan & Cakupan Data
- **Wilayah**: Indonesia dan sekitarnya (lintang `-11°` s.d. `6°`, bujur `95°` s.d. `141°`).
- **Rentang Historis**: `2024-12-01` s.d. `2026-11-30` (2 tahun).
- **Multi-Format**: JSON & XML (BMKG), CSV, GeoJSON, & QuakeML XML (USGS), serta GeoJSON & RSS XML (GDACS).
- **Filter Kejadian**: GDACS disaring khusus kejadian gempa (`eventtype = EQ`) dalam *bounding box* Indonesia.
- **Zona Waktu**: Seluruh waktu di dalam pipeline distandarisasi ke **UTC (ISO 8601)**, dengan kolom `fetched_at` dipertahankan untuk menghitung latensi `loaded_at - fetched_at`.

---

## Struktur Proyek

```text
etl-gempa/
├── docker-compose.yml          # Orkestrasi RabbitMQ, PostgreSQL, API, dan 6 role worker
├── Dockerfile                  # Image Python 3.11-slim untuk API dan worker
├── requirements.txt            # Dependensi Python (Flask, pika, Sastrawi, scikit-learn, dll.)
├── .env-example                # Template environment variable
└── app/
    ├── main.py                 # Entry point server Flask API + scheduler
    ├── __init__.py             # Setup migrasi, topologi RabbitMQ, dan APScheduler
    ├── config.py               # Konfigurasi koneksi, topologi queue, dan batas wilayah
    ├── db.py                   # Helper koneksi & eksekusi query PostgreSQL per-thread
    ├── worker.py               # Runner worker berdasarkan env WORKER_ROLE
    ├── migrate.py              # Script manual untuk membuat/memigrasikan tabel DB
    ├── download_data.py        # Pengunduh dataset 2 tahun USGS, GDACS, BMKG, & wilayah
    ├── benchmark.py            # Benchmark Skenario A (sekuensial) vs Skenario B-D (RabbitMQ)
    ├── routes/api.py           # Definisi endpoint HTTP REST API & web UI
    ├── templates/
    │   └── dashboard.html      # Web dashboard HTML + Tailwind CSS + Chart.js
    ├── controllers/ETLController.py
    ├── models/
    │   ├── RawArchive.py       # Tabel raw_archive (payload mentah JSONB)
    │   ├── EarthQuake.py       # Tabel seismic_records & felt_reports (skala MMI)
    │   ├── Alert.py            # Tabel alerts (peringatan dampak GDACS)
    │   └── Event.py            # Tabel events & event_links (hasil entity matching)
    └── services/
        ├── RabbitMQService.py  # Koneksi pika, deklarasi topic exchange + DLX, & HTTP API
        ├── ExtractService.py   # Pengambilan data mode poll (API live) & replay (lokal)
        ├── TransformService.py # Parser multi-format -> pesan clean.* & text.*.desc
        ├── NLPService.py       # Ekstraksi wilayah, MMI, tsunami, kata kunci, & TF-IDF
        ├── MatchService.py     # Entity matching lintas sumber (dt<=60s, d<=100km, dM<=0.5)
        ├── FeederService.py    # Penyimpanan idempoten (UPSERT) ke PostgreSQL
        ├── ProvisioningService.py # Unduh dataset, migrasi/reset DB, dan runner benchmark UI
        └── ETLService.py       # Orkestrator trigger job, preview, dan dispatch worker
```

---

## Cara Menjalankan

### 1. Siapkan Konfigurasi `.env`
Salin `.env-example` menjadi `.env` (jika belum ada):

```powershell
Copy-Item .env-example .env
```

### 2. Bangun & Jalankan Seluruh Kontainer
```powershell
docker compose up -d --build
```
Perintah ini akan menyalakan:
- **RabbitMQ** (`localhost:5672` untuk AMQP, `http://localhost:15672` untuk Management UI — login default `admin`/`admin` sesuai `.env`)
- **PostgreSQL** (`localhost:5434`, database `dwh`)
- **Flask API + Scheduler** (`http://localhost:8090`)
- **6 Worker Pipeline**: `worker_extract`, `worker_transform`, `worker_nlp`, `worker_match`, `worker_load`, `worker_archive`

### 3. Unduh Dataset Historis & Referensi Wilayah (Wajib untuk Mode Replay & NLP)
Jalankan perintah berikut sekali saja untuk mengunduh daftar 514 kabupaten/kota Indonesia, katalog 2 tahun USGS (72 file), data 2 tahun GDACS, serta snapshot BMKG ke `data/raw/`:

```powershell
docker compose exec -T etl_flask_api python download_data.py
```

Setelah unduhan selesai, restart `etl_flask_api` dan `worker_nlp` agar *scheduler replay* dan kamus wilayah langsung aktif:

```powershell
docker compose restart etl_flask_api worker_nlp
```

### 4. Cek Log & Antrean
```powershell
# Pantau log worker secara real-time
docker compose logs -f worker_extract worker_transform worker_nlp worker_match worker_load

# Cek status seluruh kontainer
docker compose ps
```

---

## Daftar Endpoint Web UI & REST API (`http://localhost:8090`)

| Method | Endpoint | Kegunaan |
| :--- | :--- | :--- |
| `GET` | `/` | Halaman Dashboard UI (HTML + Tailwind CSS) untuk provisioning, queue live, trigger, analisa, & benchmark |
| `GET` | `/api/health` | Cek status service dan daftar seluruh endpoint dalam format JSON |
| `GET` | `/api/preview/<source>?mode=poll\|replay&limit=20` | *Dry-run* extract + transform tanpa menyimpan ke DB/RabbitMQ (`bmkg`, `usgs`, `gdacs`) |
| `POST` / `GET` | `/trigger/<source>?mode=poll\|replay\|api_full` | Memicu job extract manual ke RabbitMQ |
| `GET` | `/api/earthquakes?limit=20` | Melihat data seismik terstandarisasi dan hasil ekstraksi NLP terbaru |
| `GET` | `/api/events?min_sources=1&limit=20` | Melihat kejadian kanonik hasil *entity matching* (pakai `min_sources=2` untuk gempa yang cocok lintas sumber) |
| `GET` | `/api/alerts?limit=20` | Melihat peringatan dampak gempa dari GDACS beserta `impact_class` |
| `GET` | `/api/felt?limit=20` | Melihat daftar wilayah yang merasakan guncangan dan skala MMI (`felt_reports`) |
| `GET` | `/api/nlp/tfidf?limit=20` | Melihat kata kunci lokasi paling khas menggunakan TF-IDF + stopword Sastrawi |
| `GET` | `/api/stats` | Ringkasan jumlah data per sumber, statistik *matching*, serta metrik throughput & latensi |
| `GET` | `/api/queues` | Memantau jumlah pesan mengantre di setiap queue RabbitMQ |
| `GET` | `/api/queues/details` | Memantau detail ready, unacked, consumer aktif, dan rate tiap queue RabbitMQ |
| `POST` | `/api/queues/purge` | Mengosongkan isi seluruh queue RabbitMQ |
| `GET` | `/api/provisioning/status` | Memantau status dataset lokal, jumlah baris tiap tabel DB, dan status task |
| `POST` | `/api/provisioning/download` | Mengunduh dataset (`all`, `regions`, `usgs`, `gdacs`, `bmkg`) di background |
| `POST` | `/api/provisioning/migrate` | Menjalankan migrasi 6 tabel DB & setup topologi RabbitMQ |
| `POST` | `/api/provisioning/reset` | Mengosongkan seluruh tabel DB & antrean RabbitMQ |
| `GET` | `/api/benchmark/results` | Membaca hasil benchmark dari `results.csv` |
| `POST` | `/api/benchmark/run` | Menjalankan skenario benchmark (`baseline` atau `rabbitmq`) dari UI |

---

## Skema Basis Data (6 Tabel Terpadu)

1. **`raw_archive`**: Arsip payload mentah (`JSONB`) beserta `msg_id`, `source`, `format`, `mode`, dan `fetched_at`.
2. **`seismic_records`**: Data parameter seismik bersih (BMKG & USGS) yang diperkaya hasil NLP (`regency`, `province`, `distance_km`, `direction`, `sea_or_land`, `tsunami_potential`, `keywords`), ditambah `fetched_at` & `loaded_at`.
3. **`felt_reports`**: Daftar wilayah terdampak guncangan beserta rentang skala MMI (`mmi_min`, `mmi_max`).
4. **`alerts`**: Peringatan gempa GDACS lengkap dengan `alert_level`, `impact_class` (`tinggi`/`sedang`/`rendah`), dan `keywords`.
5. **`events`**: Kejadian gempa kanonik hasil *entity matching* beserta jumlah sumber terkait (`n_sources`).
6. **`event_links`**: Tabel penghubung antara `seismic_records`/`alerts` (`source`, `source_id`) dengan `events.event_id` beserta `match_score`.

---

## Menjalankan Benchmark (Skenario A–D)

Pengujian membandingkan **Skenario A** (pemrosesan sekuensial dalam 1 proses tanpa RabbitMQ) melawan **Skenario B–D** (pemrosesan paralel lewat RabbitMQ dengan `1`, `2`, dan `4` worker).

> **Catatan:** Saat menjalankan benchmark penuh, pastikan scheduler latar belakang tidak ikut mengirim job replay tambahan (atur `BENCHMARK=1` pada environment `etl_flask_api` jika ingin menonaktifkan scheduler otomatis).

```powershell
# Skenario A: Baseline sekuensial tanpa RabbitMQ (tambahkan --max-days 30 untuk uji cepat)
docker compose exec -T etl_flask_api python benchmark.py baseline

# Skenario B: RabbitMQ dengan 1 worker per tahap
docker compose exec -T etl_flask_api python benchmark.py rabbitmq --label B_1worker

# Skenario C: Scale ke 2 worker paralel (worker_match tetap 1 salinan)
docker compose up -d --scale worker_extract=2 --scale worker_transform=2 --scale worker_nlp=2 --scale worker_load=2
docker compose exec -T etl_flask_api python benchmark.py rabbitmq --label C_2worker

# Skenario D: Scale ke 4 worker paralel
docker compose up -d --scale worker_extract=4 --scale worker_transform=4 --scale worker_nlp=4 --scale worker_load=4
docker compose exec -T etl_flask_api python benchmark.py rabbitmq --label D_4worker

# Buat grafik perbandingan throughput, latensi P95, dan kedalaman antrean
docker compose exec -T etl_flask_api python benchmark.py plot
```

Hasil benchmark (`results.csv` dan grafik `.png`) akan tersimpan otomatis di folder `app/benchmark_results/`.
