#!/usr/bin/env bash
# Prepare a fresh Ubuntu 24.04 host (EC2 Spot or local VM) for the reladiff baseline.
# Installs PostgreSQL 16 (local only, trust auth on the unix socket — no passwords stored),
# enables pg_stat_statements, and creates a venv with reladiff + duckdb + psycopg2.
set -euxo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y postgresql-16 postgresql-contrib python3-venv python3-pip sysstat jq
PGCONF=/etc/postgresql/16/main/postgresql.conf
cat >> "$PGCONF" <<'CONF'
shared_preload_libraries = 'pg_stat_statements'
pg_stat_statements.max = 10000
pg_stat_statements.track = all
shared_buffers = 6GB
work_mem = 256MB
maintenance_work_mem = 2GB
max_wal_size = 16GB
max_connections = 200
# A non-UTC server zone on purpose: exposes session-timezone bugs (reladiff#96).
timezone = 'Asia/Seoul'
CONF
systemctl restart postgresql
sudo -u postgres psql -c "CREATE DATABASE bench_a" || true
sudo -u postgres psql -c "CREATE DATABASE bench_b" || true
for db in bench_a bench_b; do sudo -u postgres psql -d $db -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements"; done
python3 -m venv /opt/bench
/opt/bench/bin/pip install -q "reladiff[postgresql]==0.6.0" "duckdb==1.4.*" "psycopg2-binary" "psutil" "lake-sift==0.6.0" "pyarrow"
echo SETUP_DONE
