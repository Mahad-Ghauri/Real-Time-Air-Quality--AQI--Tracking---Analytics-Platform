#!/usr/bin/env bash
# Stop the self-hosted Grafana and its local credential endpoint (cred_server.py).
# Dashboards and data sources are provisioned from files, so nothing is lost.
# Pass --purge to also delete the grafana-data volume (resets the admin password).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$HERE/.env"

DOWN_ARGS=()
[[ "${1:-}" == "--purge" ]] && DOWN_ARGS=(--volumes)

if [[ ! -f "$ENV_FILE" ]]; then
  # compose needs the env file to parse the project; an empty one is enough to stop it.
  ( umask 077; : >"$ENV_FILE" )
fi
docker compose -f "$HERE/docker-compose.yml" down "${DOWN_ARGS[@]+"${DOWN_ARGS[@]}"}"

PID_FILE="$HERE/.cred_server.pid"
if [[ -f "$PID_FILE" ]]; then
  kill "$(cat "$PID_FILE")" 2>/dev/null || true
  rm -f "$PID_FILE"
  echo "Credential endpoint stopped."
fi

if [[ ${#DOWN_ARGS[@]} -gt 0 ]]; then
  rm -f "$ENV_FILE"
  echo "Grafana stopped, volume and aws/grafana/.env deleted."
else
  # Keep only the admin password.
  grep -E '^GF_SECURITY_ADMIN_PASSWORD=' "$ENV_FILE" >"$ENV_FILE.tmp" || true
  mv "$ENV_FILE.tmp" "$ENV_FILE"
  chmod 600 "$ENV_FILE"
  echo "Grafana stopped (admin password kept in aws/grafana/.env)."
fi
