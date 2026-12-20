import psycopg2
import psycopg2.extras
from pathlib import Path

from app.config import db_params


def connect(autocommit=False):
    conn = psycopg2.connect(cursor_factory=psycopg2.extras.RealDictCursor, **db_params())
    conn.autocommit = autocommit
    return conn


def migration_files():
    root = Path(__file__).resolve().parent.parent / "migrations"
    return sorted(root.glob("*.sql"))


def apply_migrations():
    conn = connect()
    try:
        with conn.cursor() as cur:
            for path in migration_files():
                cur.execute(path.read_text(encoding="utf-8"))
        conn.commit()
    finally:
        conn.close()
