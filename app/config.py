import os
from urllib.parse import quote_plus


def db_params():
    return {
        "host": os.getenv("DB_HOST", "db"),
        "port": int(os.getenv("DB_PORT", "5432")),
        "dbname": os.getenv("DB_NAME", "dataguard"),
        "user": os.getenv("DB_USER", "dataguard"),
        "password": os.getenv("DB_PASSWORD", "dataguard"),
    }


def sqlalchemy_url():
    params = db_params()
    return (
        f"postgresql+psycopg2://{quote_plus(params['user'])}:{quote_plus(params['password'])}"
        f"@{params['host']}:{params['port']}/{params['dbname']}"
    )


def evidence_dir():
    return os.getenv("EVIDENCE_DIR", "/data/evidence")


def auto_seed_enabled():
    return os.getenv("DATAGUARD_AUTO_SEED", "1") not in ("0", "false", "False")
