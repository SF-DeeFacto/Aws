#!/usr/bin/env bash
set -euo pipefail

LIST_FILE=/home/ubuntu/sensors.txt
BASE_DIR=/srv/iotsensors

while IFS= read -r rel; do
  [[ -z "$rel" || "$rel" =~ ^\s*# ]] && continue

  abspath="$BASE_DIR/$rel"
  unit="sensor_start@$(systemd-escape --path "$abspath").service"

  echo "Enabling & starting $unit"
  sudo systemctl enable --now "$unit"

  sleep 2
done < "$LIST_FILE"