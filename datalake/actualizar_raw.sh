#!/usr/bin/env bash
# Trae las capturas del servidor del recolector (rsync) y las sube a raw/urbano en MinIO.
set -euo pipefail
cd "$(dirname "$0")/.."

# p. ej. RECOLECTOR_ORIGEN="usuario@servidor:/opt/recolector/data/raw/"
ORIGEN="${RECOLECTOR_ORIGEN:-}"

if [ -n "$ORIGEN" ]; then
    # Sin --delete: raw solo se amplía, nunca se borra nada
    rsync -av "$ORIGEN" data/raw/
else
    echo "RECOLECTOR_ORIGEN sin definir: el recolector corre en esta máquina, se omite el rsync"
fi

.venv/bin/python datalake/subir_raw.py
