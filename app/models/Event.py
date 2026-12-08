import db


class Event:
    """Model kejadian gempa kanonik hasil entity matching lintas sumber (events) dan tautan sumbernya (event_links)."""

    @classmethod
    def run_migration(cls):
        """Membuat tabel events & event_links serta me-rename tabel events lama jika terdeteksi."""
        legacy = db.run("""
            SELECT 1 FROM information_schema.columns
            WHERE table_name = 'events' AND column_name = 'routing_key'
            LIMIT 1;
        """, fetch='one')
        if legacy:
            db.run("ALTER TABLE events RENAME TO legacy_batch_events;")
            print("[MIGRATION] Renamed legacy 'events' table to 'legacy_batch_events'.")

        db.run("""
            CREATE TABLE IF NOT EXISTS events (
                event_id   TEXT PRIMARY KEY,
                event_time TIMESTAMPTZ,
                latitude   DOUBLE PRECISION,
                longitude  DOUBLE PRECISION,
                magnitude  REAL,
                n_sources  INT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            CREATE INDEX IF NOT EXISTS idx_events_time ON events(event_time);

            CREATE TABLE IF NOT EXISTS event_links (
                source      TEXT NOT NULL,
                source_id   TEXT NOT NULL,
                event_id    TEXT REFERENCES events(event_id) ON DELETE CASCADE,
                match_score REAL,
                PRIMARY KEY (source, source_id)
            );
            CREATE INDEX IF NOT EXISTS idx_event_links_eid ON event_links(event_id);
        """)
        print("[MIGRATION] Tables 'events' & 'event_links' ready.")

    @classmethod
    def upsert_matched(cls, matched_event: dict):
        """Menyimpan atau memperbarui kejadian kanonik beserta seluruh tautan sumber pembentuknya."""
        db.run("""
            INSERT INTO events (event_id, event_time, latitude, longitude, magnitude, n_sources)
            VALUES (%(event_id)s, %(event_time)s, %(latitude)s, %(longitude)s, %(magnitude)s, %(n_sources)s)
            ON CONFLICT (event_id) DO UPDATE SET
                n_sources  = EXCLUDED.n_sources,
                event_time = EXCLUDED.event_time,
                latitude   = EXCLUDED.latitude,
                longitude  = EXCLUDED.longitude,
                magnitude  = EXCLUDED.magnitude,
                updated_at = now();
        """, matched_event)
        for link in matched_event.get('links', []):
            db.run("""
                INSERT INTO event_links (source, source_id, event_id, match_score)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (source, source_id) DO UPDATE SET
                    event_id    = EXCLUDED.event_id,
                    match_score = EXCLUDED.match_score;
            """, (link['source'], link['source_id'], matched_event['event_id'], link['match_score']))

    @classmethod
    def get_recent(cls, limit: int = 20, min_sources: int = 1) -> list:
        """Mengambil kejadian kanonik terbaru yang memiliki minimal min_sources sumber terhubung."""
        rows = db.run("""
            SELECT e.event_id, e.event_time, e.latitude, e.longitude, e.magnitude, e.n_sources,
                   COALESCE(
                       json_agg(json_build_object(
                           'source', l.source, 'source_id', l.source_id, 'match_score', l.match_score
                       )) FILTER (WHERE l.source IS NOT NULL),
                       '[]'::json
                   ) AS links
            FROM events e
            LEFT JOIN event_links l ON l.event_id = e.event_id
            WHERE e.n_sources >= %s
            GROUP BY e.event_id
            ORDER BY e.event_time DESC NULLS LAST
            LIMIT %s;
        """, (min_sources, limit), fetch='all') or []
        keys = ['event_id', 'event_time', 'latitude', 'longitude', 'magnitude', 'n_sources', 'links']
        return [{k: (v.isoformat() if hasattr(v, 'isoformat') else v) for k, v in zip(keys, row)} for row in rows]

    @classmethod
    def get_match_stats(cls) -> list:
        """Menghitung distribusi jumlah kejadian kanonik berdasarkan banyaknya sumber yang cocok."""
        rows = db.run("""
            SELECT n_sources, COUNT(*)
            FROM events
            GROUP BY n_sources
            ORDER BY n_sources;
        """, fetch='all') or []
        return [{'n_sources': row[0], 'total_events': row[1]} for row in rows]
