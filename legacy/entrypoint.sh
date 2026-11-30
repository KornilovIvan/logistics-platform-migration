#!/bin/sh
set -eu

PORT="${PORT:-8080}"
WEB_CONCURRENCY="${WEB_CONCURRENCY:-2}"
CELERY_CONCURRENCY="${CELERY_CONCURRENCY:-2}"
DB_WAIT_TIMEOUT="${DB_WAIT_TIMEOUT:-60}"
REDIS_WAIT_TIMEOUT="${REDIS_WAIT_TIMEOUT:-60}"

wait_for_postgres() {
  python - <<PY
import os, sys, time
from sqlalchemy import create_engine, text

url = os.environ.get("DATABASE_URL") or os.environ.get("DATABASE_URL_LEGACY")
if not url:
    sys.exit("DATABASE_URL or DATABASE_URL_LEGACY is not set")
if url.startswith("postgres://"):
    url = "postgresql+psycopg2://" + url[len("postgres://"):]
elif url.startswith("postgresql://"):
    url = "postgresql+psycopg2://" + url[len("postgresql://"):]

timeout = int(os.environ.get("DB_WAIT_TIMEOUT", "60"))
engine = create_engine(url, pool_pre_ping=True)
deadline = time.time() + timeout
last = None
while time.time() < deadline:
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        print("postgres is ready", flush=True)
        raise SystemExit(0)
    except SystemExit:
        raise
    except Exception as exc:
        last = exc
        time.sleep(1)
sys.exit(f"postgres not ready after {timeout}s: {last}")
PY
}

wait_for_redis() {
  python - <<PY
import os, sys, time
import redis

url = os.environ.get("REDIS_URL") or os.environ.get("CELERY_BROKER_URL")
if not url:
    print("REDIS_URL not set, skip redis wait", flush=True)
    raise SystemExit(0)

timeout = int(os.environ.get("REDIS_WAIT_TIMEOUT", "60"))
client = redis.from_url(url)
deadline = time.time() + timeout
last = None
while time.time() < deadline:
    try:
        client.ping()
        print("redis is ready", flush=True)
        raise SystemExit(0)
    except SystemExit:
        raise
    except Exception as exc:
        last = exc
        time.sleep(1)
sys.exit(f"redis not ready after {timeout}s: {last}")
PY
}

init_schema() {
  python - <<'PY'
from app.db import init_db

init_db()
print("database schema is up to date", flush=True)
PY
}

if [ "${SKIP_WAIT:-0}" != "1" ]; then
  wait_for_postgres
  wait_for_redis
fi

if [ "${SKIP_INIT:-0}" != "1" ]; then
  init_schema
fi

role="${1:-api}"
if [ "$#" -gt 0 ]; then
  shift
fi

case "${role}" in
  api)
    exec gunicorn --bind "0.0.0.0:${PORT}" --workers "${WEB_CONCURRENCY}" app.wsgi:app
    ;;
  worker)
    exec celery -A app.tasks.celery worker \
      -l "${LOG_LEVEL:-info}" \
      --concurrency="${CELERY_CONCURRENCY}" "$@"
    ;;
  init)
    echo "initialization complete"
    ;;
  *)
    exec "${role}" "$@"
    ;;
esac
