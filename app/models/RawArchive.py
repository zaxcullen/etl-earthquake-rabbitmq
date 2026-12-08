import json
import db


class RawArchive:
    """Model untuk menyimpan arsip payload mentah (JSONB) dari seluruh sumber sebelum diolah."""

    @classmethod
    def run_migration(cls):
        """Membuat tabel raw_archive dan indeks sumber jika belum ada."""
        db.run("""
            CREATE TABLE IF NOT EXISTS raw_archive (
                msg_id     TEXT PRIMARY KEY,
                source     TEXT NOT NULL,
                format     TEXT NOT NULL,
                mode       TEXT NOT NULL,
                fetched_at TIMESTAMPTZ,
                payload    JSONB,
                loaded_at  TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            CREATE INDEX IF NOT EXISTS idx_raw_archive_source ON raw_archive(source);
        """)
        print("[MIGRATION] Table 'raw_archive' ready.")

    @classmethod
    def upsert(cls, message: dict):
        """Menyimpan payload mentah secara idempoten (abaikan jika msg_id sudah pernah diarsipkan)."""
        payload = message.get('payload')
        if not isinstance(payload, (dict, list)):
            payload = {'raw': payload}
        db.run("""
            INSERT INTO raw_archive (msg_id, source, format, mode, fetched_at, payload)
            VALUES (%s, %s, %s, %s, %s, %s::jsonb)
            ON CONFLICT (msg_id) DO NOTHING;
        """, (
            message['msg_id'],
            message['source'],
            message['format'],
            message.get('mode', 'poll'),
            message.get('fetched_at'),
            json.dumps(payload, default=str),
        ))
