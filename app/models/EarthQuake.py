import db


class EarthQuake:
    """Model untuk mengelola tabel seismic_records (parameter seismik + NLP) dan felt_reports (MMI)."""

    @classmethod
    def run_migration(cls):
        """Membuat tabel seismic_records, felt_reports, dan indeks query yang dibutuhkan."""
        db.run("""
            CREATE TABLE IF NOT EXISTS seismic_records (
                source            TEXT NOT NULL,
                source_id         TEXT NOT NULL,
                event_time        TIMESTAMPTZ,
                latitude          DOUBLE PRECISION,
                longitude         DOUBLE PRECISION,
                depth_km          REAL,
                magnitude         REAL,
                mag_type          TEXT,
                place             TEXT,
                regency           TEXT,
                province          TEXT,
                distance_km       INT,
                direction         TEXT,
                sea_or_land       TEXT,
                tsunami_potential TEXT,
                keywords          TEXT[],
                fetched_at        TIMESTAMPTZ,
                loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (source, source_id)
            );
            CREATE INDEX IF NOT EXISTS idx_sr_source     ON seismic_records(source);
            CREATE INDEX IF NOT EXISTS idx_sr_event_time ON seismic_records(event_time);
            CREATE INDEX IF NOT EXISTS idx_sr_magnitude  ON seismic_records(magnitude);

            CREATE TABLE IF NOT EXISTS felt_reports (
                source    TEXT NOT NULL,
                source_id TEXT NOT NULL,
                region    TEXT NOT NULL,
                mmi_min   INT,
                mmi_max   INT,
                PRIMARY KEY (source, source_id, region)
            );
        """)
        print("[MIGRATION] Tables 'seismic_records' & 'felt_reports' ready.")

    @classmethod
    def upsert_seismic(cls, record: dict) -> bool:
        """Menyisipkan atau memperbarui parameter seismik serta mempertahankan fetched_at paling awal."""
        row = db.run("""
            INSERT INTO seismic_records (
                source, source_id, event_time, latitude, longitude,
                depth_km, magnitude, mag_type, place, tsunami_potential, fetched_at
            )
            VALUES (
                %(source)s, %(source_id)s, %(event_time)s, %(latitude)s, %(longitude)s,
                %(depth_km)s, %(magnitude)s, %(mag_type)s, %(place)s, %(tsunami_potential)s, %(fetched_at)s
            )
            ON CONFLICT (source, source_id) DO UPDATE SET
                event_time        = COALESCE(EXCLUDED.event_time, seismic_records.event_time),
                latitude          = COALESCE(EXCLUDED.latitude, seismic_records.latitude),
                longitude         = COALESCE(EXCLUDED.longitude, seismic_records.longitude),
                depth_km          = COALESCE(EXCLUDED.depth_km, seismic_records.depth_km),
                magnitude         = COALESCE(EXCLUDED.magnitude, seismic_records.magnitude),
                mag_type          = COALESCE(EXCLUDED.mag_type, seismic_records.mag_type),
                place             = COALESCE(EXCLUDED.place, seismic_records.place),
                tsunami_potential = COALESCE(seismic_records.tsunami_potential, EXCLUDED.tsunami_potential),
                fetched_at        = COALESCE(seismic_records.fetched_at, EXCLUDED.fetched_at),
                loaded_at         = now()
            RETURNING (xmax = 0) AS inserted;
        """, record, fetch='one')
        return bool(row and row[0])

    @classmethod
    def upsert_nlp(cls, nlp_data: dict):
        """Melengkapi kolom hasil NLP pada seismic_records dan menyimpan daftar guncangan ke felt_reports."""
        db.run("""
            INSERT INTO seismic_records (
                source, source_id, regency, province, distance_km, direction,
                sea_or_land, tsunami_potential, keywords, fetched_at
            )
            VALUES (
                %(source)s, %(source_id)s, %(regency)s, %(province)s, %(distance_km)s, %(direction)s,
                %(sea_or_land)s, %(tsunami_potential)s, %(keywords)s, %(fetched_at)s
            )
            ON CONFLICT (source, source_id) DO UPDATE SET
                regency           = COALESCE(EXCLUDED.regency, seismic_records.regency),
                province          = COALESCE(EXCLUDED.province, seismic_records.province),
                distance_km       = COALESCE(EXCLUDED.distance_km, seismic_records.distance_km),
                direction         = COALESCE(EXCLUDED.direction, seismic_records.direction),
                sea_or_land       = COALESCE(EXCLUDED.sea_or_land, seismic_records.sea_or_land),
                tsunami_potential = COALESCE(EXCLUDED.tsunami_potential, seismic_records.tsunami_potential),
                keywords          = COALESCE(EXCLUDED.keywords, seismic_records.keywords),
                fetched_at        = COALESCE(seismic_records.fetched_at, EXCLUDED.fetched_at),
                loaded_at         = now();
        """, nlp_data)
        for felt_item in nlp_data.get('felt', []):
            db.run("""
                INSERT INTO felt_reports (source, source_id, region, mmi_min, mmi_max)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (source, source_id, region) DO UPDATE SET
                    mmi_min = LEAST(felt_reports.mmi_min, EXCLUDED.mmi_min),
                    mmi_max = GREATEST(felt_reports.mmi_max, EXCLUDED.mmi_max);
            """, (nlp_data['source'], nlp_data['source_id'], felt_item['region'],
                  felt_item['mmi_min'], felt_item['mmi_max']))

    @classmethod
    def get_recent(cls, limit: int = 20) -> list:
        """Mengambil daftar record seismik terbaru yang sudah memiliki event_time."""
        rows = db.run("""
            SELECT source, source_id, event_time, magnitude, mag_type, depth_km,
                   latitude, longitude, place, regency, province, sea_or_land,
                   tsunami_potential, keywords, fetched_at, loaded_at
            FROM seismic_records
            WHERE event_time IS NOT NULL
            ORDER BY event_time DESC
            LIMIT %s;
        """, (limit,), fetch='all') or []
        keys = ['source', 'source_id', 'event_time', 'magnitude', 'mag_type', 'depth_km',
                'latitude', 'longitude', 'place', 'regency', 'province', 'sea_or_land',
                'tsunami_potential', 'keywords', 'fetched_at', 'loaded_at']
        return [{k: (v.isoformat() if hasattr(v, 'isoformat') else v) for k, v in zip(keys, row)} for row in rows]

    @classmethod
    def get_felt_reports(cls, limit: int = 20) -> list:
        """Mengambil laporan guncangan (skala MMI) diurutkan dari intensitas MMI tertinggi."""
        rows = db.run("""
            SELECT f.source, f.source_id, f.region, f.mmi_min, f.mmi_max,
                   s.magnitude, s.event_time
            FROM felt_reports f
            LEFT JOIN seismic_records s ON s.source = f.source AND s.source_id = f.source_id
            ORDER BY f.mmi_max DESC, s.event_time DESC NULLS LAST
            LIMIT %s;
        """, (limit,), fetch='all') or []
        keys = ['source', 'source_id', 'region', 'mmi_min', 'mmi_max', 'magnitude', 'event_time']
        return [{k: (v.isoformat() if hasattr(v, 'isoformat') else v) for k, v in zip(keys, row)} for row in rows]

    @classmethod
    def get_summary_stats(cls) -> list:
        """Menghitung jumlah record, rata-rata magnitudo, rentang waktu, dan cakupan NLP per sumber."""
        rows = db.run("""
            SELECT source, COUNT(*), ROUND(AVG(magnitude)::numeric, 2),
                   MIN(event_time), MAX(event_time),
                   COUNT(*) FILTER (WHERE regency IS NOT NULL) AS nlp_enriched
            FROM seismic_records
            GROUP BY source
            ORDER BY source;
        """, fetch='all') or []
        return [{
            'source': row[0],
            'total_records': row[1],
            'avg_magnitude': float(row[2] or 0),
            'first_event': str(row[3]),
            'last_event': str(row[4]),
            'nlp_enriched': row[5],
        } for row in rows]

    @classmethod
    def get_benchmark_metrics(cls, source: str = 'usgs') -> dict:
        """Menghitung metrik benchmark (jumlah record, durasi, throughput, latensi P50 dan P95)."""
        row = db.run("""
            SELECT COUNT(*) AS total_count,
                   EXTRACT(EPOCH FROM MAX(loaded_at) - MIN(fetched_at)) AS duration_sec,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM loaded_at - fetched_at)) AS p50,
                   percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM loaded_at - fetched_at)) AS p95
            FROM seismic_records
            WHERE source = %s AND fetched_at IS NOT NULL;
        """, (source,), fetch='one')
        if not row or not row[0]:
            return {'n': 0, 'duration_sec': 0.0, 'throughput': 0.0, 'latency_p50': 0.0, 'latency_p95': 0.0}
        count, duration_sec, p50, p95 = row
        duration_sec = float(duration_sec or 0)
        return {
            'n': int(count),
            'duration_sec': round(duration_sec, 3),
            'throughput': round(count / duration_sec, 2) if duration_sec > 0 else 0.0,
            'latency_p50': round(float(p50 or 0), 4),
            'latency_p95': round(float(p95 or 0), 4),
        }
