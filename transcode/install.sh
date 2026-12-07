#!/usr/bin/env bash
set -euo pipefail

SERVICE=transcode-mqtt.service
LOGROTATE_SERVICE=transcode-mqtt-logrotate.service
LOGROTATE_TIMER=transcode-mqtt-logrotate.timer
RESCAN_SERVICE=transcode-rescan.service
RESCAN_TIMER=transcode-rescan.timer
LOCK_FILE=/var/lock/vaapi.lock
PROJECT_DIR=/opt/ripping-toolchain
ENV_FILE=/etc/transcode-mqtt.env

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

# Resolve uv from the same system-wide search path used by systemd.
uv_path=$(PATH="$(systemd-path search-binaries-default)" command -v uv) || {
  echo "Install uv in the systemd executable search path first." >&2
  exit 1
}

if [[ "${INSTALL_ENV:-0}" == "1" || ! -e "$ENV_FILE" ]]; then
  if [[ ! -r etc/transcode-mqtt.env ]]; then
    echo "Create transcode/etc/transcode-mqtt.env from the example before installing." >&2
    exit 1
  fi
fi

echo "Syncing locked Python dependencies..."
install -d -m 0755 "$PROJECT_DIR/transcode"
install -m 0644 ../pyproject.toml ../uv.lock "$PROJECT_DIR/"
"$uv_path" sync --project "$PROJECT_DIR" --locked --no-dev

echo "Waiting for transcode to be idle (no lock, no ffmpeg child)..."
while :; do
  lock_busy=false
  if fuser "$LOCK_FILE" >/dev/null 2>&1; then
    lock_busy=true
  fi

  main_pid=$(systemctl show -p MainPID --value "$SERVICE" 2>/dev/null || echo 0)
  ffmpeg_busy=false
  if [[ "$main_pid" != "0" && "$main_pid" != "" ]]; then
    # Older installs run Python directly. With uv, Python is a child of MainPID.
    worker_pids=$(pgrep -d , -P "$main_pid" -x 'python[0-9.]*' || true)
    if pgrep -P "${main_pid}${worker_pids:+,$worker_pids}" -x ffmpeg >/dev/null 2>&1; then
      ffmpeg_busy=true
    fi
  fi

  if [[ "$lock_busy" == false && "$ffmpeg_busy" == false ]]; then
    break
  fi

  echo "  busy (lock=$lock_busy ffmpeg=$ffmpeg_busy); sleeping 5s..."
  sleep 5
done

echo "Stopping $SERVICE..."
if systemctl is-active --quiet "$SERVICE"; then
  systemctl stop "$SERVICE"
else
  echo "  service not active; skipping stop"
fi

echo "Installing files..."
install -o root -g root -m 0644 transcode-mqtt.service /etc/systemd/system/transcode-mqtt.service
install -o root -g root -m 0644 transcode-mqtt-logrotate.service /etc/systemd/system/transcode-mqtt-logrotate.service
install -o root -g root -m 0644 transcode-mqtt-logrotate.timer /etc/systemd/system/transcode-mqtt-logrotate.timer
install -o root -g root -m 0644 transcode-rescan.service /etc/systemd/system/transcode-rescan.service
install -o root -g root -m 0644 transcode-rescan.timer /etc/systemd/system/transcode-rescan.timer
install -o root -g root -m 0644 transcode_mqtt.py rescan.py "$PROJECT_DIR/transcode/"
if [[ "${INSTALL_ENV:-0}" == "1" || ! -e "$ENV_FILE" ]]; then
  install -o root -g root -m 0600 etc/transcode-mqtt.env "$ENV_FILE"
else
  echo "  preserving existing /etc/transcode-mqtt.env (set INSTALL_ENV=1 to replace)"
fi
install -o root -g root -m 0644 etc/transcode-mqtt.logrotate /etc/logrotate.d/transcode-mqtt

echo "Reloading systemd daemon..."
systemctl daemon-reload

echo "Enabling log rotation timer..."
systemctl enable --now "$LOGROTATE_TIMER"

echo "Starting $SERVICE..."
systemctl enable --now "$SERVICE"

echo "Enabling reconciliation timer..."
systemctl enable --now "$RESCAN_TIMER"

echo "Done."
