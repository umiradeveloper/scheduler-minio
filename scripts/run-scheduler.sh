#!/usr/bin/env bash
set -euo pipefail
cd /opt/minio-sync
exec /usr/bin/node /opt/minio-sync/src/scheduler.js
