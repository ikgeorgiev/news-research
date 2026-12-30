#!/bin/sh
set -eu

# The first start continues with the discovery state that .\dev keeps in the data folder.
for name in financialcontent.sqlite marketminute.sqlite; do
    if [ ! -e "/app/state/$name" ] && [ -e "/app/data/$name" ]; then
        cp /app/data/"$name"* /app/state/
    fi
done

echo "Running Alembic migrations..."
python migrate.py

echo "Starting uvicorn..."
exec uvicorn app.main:app --host 0.0.0.0 --port 8000 --timeout-graceful-shutdown 5
