#!/usr/bin/env bash
# Daily job: SUNAT and OECE (bronze + silver + checks), then gold (award risk + checks).
set -euo pipefail

PROJECT_DIR="$HOME/projects/peru-procurement-risk-lakehouse"
LANDING_DIR="$HOME/data/landing/sunat_padron"
LOG_DIR="$HOME/data/logs"
URL="http://www2.sunat.gob.pe/padron_reducido_ruc.zip"
TODAY="$(date +%F)"
ZIP="$LANDING_DIR/padron_reducido_ruc_${TODAY}.zip"

mkdir -p "$LANDING_DIR" "$LOG_DIR"
exec >> "$LOG_DIR/daily_sunat_${TODAY}.log" 2>&1

echo "=== $(date) start ==="
if [[ ! -s "$ZIP" ]]; then
  curl -fsSL --retry 3 --retry-delay 60 -o "$ZIP.part" "$URL"
  mv "$ZIP.part" "$ZIP"
else
  echo "ZIP for $TODAY already downloaded, skipping download"
fi

cd "$PROJECT_DIR"
source .venv/bin/activate
python -m lakehouse.bronze.sunat_padron "$ZIP"
python -m lakehouse.quality.checks bronze
python -m lakehouse.silver.sunat_supplier
python -m lakehouse.quality.checks silver
python -m lakehouse.bronze.oece
python -m lakehouse.silver.oece_award
python -m lakehouse.quality.oece_checks
python -m lakehouse.gold.award_risk
python -m lakehouse.quality.gold_checks
echo "=== $(date) done ==="
