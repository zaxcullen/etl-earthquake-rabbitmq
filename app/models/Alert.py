import db


class Alert:
    """Model untuk menyimpan peringatan dampak gempa dari GDACS beserta hasil klasifikasi NLP."""

    @classmethod
    def run_migration(cls):
        """Membuat tabel alerts dan indeks waktu kejadian jika belum ada."""
        db.run("""
            CREATE TABLE IF NOT EXISTS alerts (
                gdacs_id     TEXT PRIMARY KEY,
                event_time   TIMESTAMPTZ,
                latitude     DOUBLE PRECISION,
                longitude    DOUBLE PRECISION,
                magnitude    REAL,
                alert_level  TEXT,
                description  TEXT,
                keywords     TEXT[],
                impact_class TEXT,
                fetched_at   TIMESTAMPTZ,
                loaded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            CREATE INDEX IF NOT EXISTS idx_alerts_time ON alerts(event_time);
        """)
        print("[MIGRATION] Table 'alerts' ready.")

    @classmethod
    def upsert_alert(cls, alert_data: dict):
        """Menyisipkan atau memperbarui parameter peringatan GDACS dengan urutan kedatangan bebas."""
        db.run("""
            INSERT INTO alerts (
                gdacs_id, event_time, latitude, longitude, magnitude,
                alert_level, description, fetched_at
            )
            VALUES (
                %(gdacs_id)s, %(event_time)s, %(latitude)s, %(longitude)s, %(magnitude)s,
                %(alert_level)s, %(description)s, %(fetched_at)s
            )
            ON CONFLICT (gdacs_id) DO UPDATE SET
                event_time  = COALESCE(alerts.event_time, EXCLUDED.event_time),
                latitude    = COALESCE(EXCLUDED.latitude, alerts.latitude),
                longitude   = COALESCE(EXCLUDED.longitude, alerts.longitude),
                magnitude   = COALESCE(EXCLUDED.magnitude, alerts.magnitude),
                alert_level = COALESCE(EXCLUDED.alert_level, alerts.alert_level),
                description = COALESCE(EXCLUDED.description, alerts.description),
                fetched_at  = COALESCE(alerts.fetched_at, EXCLUDED.fetched_at),
                loaded_at   = now();
        """, alert_data)

    @classmethod
    def upsert_nlp(cls, nlp_data: dict):
        """Menambahkan hasil ekstraksi kata kunci dan klasifikasi tingkat dampak (impact_class) ke alerts."""
        db.run("""
            INSERT INTO alerts (gdacs_id, keywords, impact_class, fetched_at)
            VALUES (%(source_id)s, %(keywords)s, %(impact_class)s, %(fetched_at)s)
            ON CONFLICT (gdacs_id) DO UPDATE SET
                keywords     = COALESCE(EXCLUDED.keywords, alerts.keywords),
                impact_class = COALESCE(EXCLUDED.impact_class, alerts.impact_class),
                fetched_at   = COALESCE(alerts.fetched_at, EXCLUDED.fetched_at),
                loaded_at    = now();
        """, nlp_data)

    @classmethod
    def get_recent(cls, limit: int = 20) -> list:
        """Mengambil daftar peringatan GDACS terbaru."""
        rows = db.run("""
            SELECT gdacs_id, event_time, latitude, longitude, magnitude,
                   alert_level, impact_class, description, keywords, fetched_at, loaded_at
            FROM alerts
            ORDER BY event_time DESC NULLS LAST
            LIMIT %s;
        """, (limit,), fetch='all') or []
        keys = ['gdacs_id', 'event_time', 'latitude', 'longitude', 'magnitude',
                'alert_level', 'impact_class', 'description', 'keywords', 'fetched_at', 'loaded_at']
        return [{k: (v.isoformat() if hasattr(v, 'isoformat') else v) for k, v in zip(keys, row)} for row in rows]
