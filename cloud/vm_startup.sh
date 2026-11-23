#!/bin/bash
set -euo pipefail
exec > >(tee -a /var/log/pems-setup.log) 2>&1
apt-get update -qq
apt-get install -y -qq python3-venv openjdk-17-jre-headless unzip
mkdir -p /opt/pems /var/lib/pems/metadata
# Scope is the project's dedicated bucket, supplied in instance metadata.
PEMS_BUCKET=$(curl -fsS -H 'Metadata-Flavor: Google' http://metadata.google.internal/computeMetadata/v1/instance/attributes/pems-bucket)
PEMS_BUNDLE=$(curl -fsS -H 'Metadata-Flavor: Google' http://metadata.google.internal/computeMetadata/v1/instance/attributes/pems-bundle || true)
PEMS_BUNDLE=${PEMS_BUNDLE:-gs://$PEMS_BUCKET/code/project.zip}
gcloud storage cp "$PEMS_BUNDLE" /opt/pems/project.zip
unzip -o -q /opt/pems/project.zip -d /opt/pems/project
python3 -m venv /opt/pems/venv
/opt/pems/venv/bin/pip install -q 'pyspark==3.5.3' 'duckdb>=1.4,<2' 'pandas>=2.2,<3' 'pyarrow>=18,<24' google-cloud-storage 'setuptools>=68,<80'
/opt/pems/venv/bin/pip install --no-deps -e /opt/pems/project
gcloud storage rsync --recursive "gs://$PEMS_BUCKET/bronze/metadata" /var/lib/pems/metadata
cat > /etc/systemd/system/pems-poll.service <<EOF
[Unit]
Description=PeMS arrivals and Caltrans streaming context
After=network-online.target
[Service]
Type=oneshot
Environment=PEMS_BUCKET=$PEMS_BUCKET
Environment=PEMS_STATE=/var/lib/pems
Environment=PYSPARK_PYTHON=/opt/pems/venv/bin/python
Environment="PYSPARK_SUBMIT_ARGS=--driver-memory 1g pyspark-shell"
WorkingDirectory=/opt/pems/project
ExecStart=/opt/pems/venv/bin/python cloud/live_tick.py
TimeoutStartSec=280
EOF
cat > /etc/systemd/system/pems-poll.timer <<'EOF'
[Unit]
Description=Poll and process traffic context every five minutes
[Timer]
OnBootSec=30s
OnUnitActiveSec=300s
Persistent=true
[Install]
WantedBy=timers.target
EOF
cat > /etc/systemd/system/pems-stop.service <<'EOF'
[Service]
Type=oneshot
ExecStart=/usr/sbin/shutdown -h now
EOF
cat > /etc/systemd/system/pems-stop.timer <<'EOF'
[Timer]
OnCalendar=2026-12-12 06:30:00 UTC
Persistent=true
[Install]
WantedBy=timers.target
EOF
systemctl daemon-reload
systemctl enable --now pems-poll.timer pems-stop.timer
