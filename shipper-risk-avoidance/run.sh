#!/usr/bin/env bash
# ============================================================
# Shipper Risk Avoidance — startup script
# ============================================================
set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

echo "==> Installing dependencies..."
pip install -q -r requirements.txt

echo "==> Seeding database..."
python -m data.seed

echo "==> Starting server at http://localhost:8000"
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
