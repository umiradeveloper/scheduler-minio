# Linux Scheduler + Kafka + MinIO (Node.js)

Production-oriented Node.js implementation for `/data/documents`, scanned every five
minutes. Kafka carries file events; a long-running consumer checks object existence and
uploads only missing objects to MinIO.

## Behavior

- Object key is the source-relative path, preserving subdirectories.
- If the key exists in MinIO, it is skipped (even if local content changed). This is the
  requested `existence` policy.
- Files modified in the last 30 seconds are deferred to a later scan.
- Worker checks source path containment and file size before upload, then confirms the
  uploaded object size.
- Kafka consumer commits offsets only after successful skip/upload, or after DLQ publish
  is acknowledged.
- Retry uses exponential backoff with jitter; after 5 failures, event is sent to
  `document-upload-dlq`.
- Processing is at-least-once, not exactly-once. The existence check makes repeated
  events safe for the requested skip-if-present policy.

## 1. Requirements

- Ubuntu 22.04/24.04 (or compatible Linux)
- Node.js 20 LTS or newer
- Existing Kafka cluster reachable from this Linux host
- MinIO S3 API reachable from this Linux host
- Kafka CLI tools for topic creation (or ask your Kafka administrator)

Install Node.js using your organization's approved repository/package source. Verify:

```bash
node --version
npm --version
```

## 2. Install application

Copy/extract this project to `/opt/minio-sync`, then:

```bash
sudo apt update
sudo apt install -y cron logrotate
sudo mkdir -p /opt/minio-sync /var/log/minio-sync /data/documents
sudo useradd --system --home /opt/minio-sync --shell /usr/sbin/nologin miniosync || true
```

Ensure `miniosync` can read the source documents. Use the correct existing group:

```bash
sudo usermod -aG <group-pemilik-dokumen> miniosync
sudo chmod 750 /data/documents
```

Do not use `chmod 777`. Apply read/traverse permissions to nested folders and files
according to your organization's access policy. If the source directory is owned by a
different service account, ACLs may be preferable:

```bash
sudo setfacl -R -m u:miniosync:rX /data/documents
sudo setfacl -R -d -m u:miniosync:rX /data/documents
```

Then install dependencies:

```bash
cd /opt/minio-sync
sudo npm ci --omit=dev
sudo chown -R root:miniosync /opt/minio-sync
sudo chmod -R o-rwx /opt/minio-sync
sudo cp .env.example .env
sudo chown root:miniosync .env
sudo chmod 640 .env
sudo mkdir -p /var/log/minio-sync
sudo chown miniosync:miniosync /var/log/minio-sync
```

`npm ci` requires a committed `package-lock.json`. If this is a fresh extracted project
without one, run `npm install --omit=dev` once to generate it, then use `npm ci` on later
deployments.

## 3. Configure `.env`

```bash
sudo nano /opt/minio-sync/.env
```

For your MinIO reverse proxy:

```env
MINIO_ENDPOINT=api-minio.simumira.com
MINIO_PORT=443
MINIO_USE_SSL=true
MINIO_BUCKET=documents
```

`MINIO_ENDPOINT` is hostname only (no `https://`). This is the S3 API endpoint, not the
MinIO Console. Do not use port 9001. If connecting directly to MinIO's S3 API, use its
actual API port, commonly 9000, and set SSL according to the endpoint.

Kafka example:

```env
KAFKA_BROKERS=10.0.0.10:9092,10.0.0.11:9092
KAFKA_TOPIC=document-upload
KAFKA_DLQ_TOPIC=document-upload-dlq
KAFKA_GROUP_ID=minio-upload-worker
```

For Kafka SASL, set `KAFKA_SSL=true` when using SASL_SSL, and populate mechanism,
username, and password. For TLS-only, set `KAFKA_SSL=true` and leave SASL mechanism blank.
Keep secrets out of source control and restrict `.env` permissions.

The MinIO JavaScript SDK verifies TLS certificates using the Node.js trust store. For
private CA certificates, install the CA into the OS trust store. Do not disable TLS
verification in production.

## 4. Create Kafka topics

Run on a host with Kafka CLI tools; substitute broker address. Replication factor 1 is
for a single-broker environment only:

```bash
kafka-topics.sh --bootstrap-server 10.0.0.10:9092 \
  --create --if-not-exists --topic document-upload \
  --partitions 3 --replication-factor 1

kafka-topics.sh --bootstrap-server 10.0.0.10:9092 \
  --create --if-not-exists --topic document-upload-dlq \
  --partitions 3 --replication-factor 1
```

For production multi-broker clusters, choose replication factor and `min.insync.replicas`
according to Kafka operations policy (often replication factor 3). Ensure the worker
principal has read access to the upload topic, write access to DLQ, and group permissions.

## 5. Install worker systemd service

```bash
sudo cp systemd/minio-kafka-worker.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now minio-kafka-worker
sudo systemctl status minio-kafka-worker
```

Logs:

```bash
sudo journalctl -u minio-kafka-worker -f
```

## 6. Schedule scan every 5 minutes

Install cron for `miniosync`:

```bash
sudo crontab -u miniosync -e
```

Add this exact entry:

```cron
*/5 * * * * flock -n /tmp/minio-sync-scheduler.lock /opt/minio-sync/scripts/run-scheduler.sh >> /var/log/minio-sync/scheduler.log 2>&1
```

Make script executable:

```bash
sudo chmod 750 /opt/minio-sync/scripts/run-scheduler.sh
sudo chown root:miniosync /opt/minio-sync/scripts/run-scheduler.sh
```

Install logrotate:

```bash
sudo cp logrotate/minio-sync-scheduler /etc/logrotate.d/minio-sync-scheduler
sudo chmod 644 /etc/logrotate.d/minio-sync-scheduler
```

Application worker logs go to journald (structured JSON). Scheduler output is redirected
to `scheduler.log` and rotated daily.

## 7. Test end-to-end

Run scheduler once:

```bash
sudo -u miniosync /usr/bin/node /opt/minio-sync/src/scheduler.js
```

Watch worker:

```bash
sudo journalctl -u minio-kafka-worker -f
```

Create a test file:

```bash
echo "test MinIO sync" | sudo tee /data/documents/test-minio.txt
sudo chown miniosync:miniosync /data/documents/test-minio.txt
```

Wait 30 seconds (or set `MIN_SCAN_AGE_SECONDS=0` for a controlled test), then run the
scheduler. The worker should log `document_uploaded`. Run scheduler again; it should log
`document_skipped_exists`.

## 8. Operational commands

```bash
sudo systemctl restart minio-kafka-worker
sudo systemctl stop minio-kafka-worker
sudo systemctl start minio-kafka-worker
sudo systemctl status minio-kafka-worker
sudo journalctl -u minio-kafka-worker --since today
tail -f /var/log/minio-sync/scheduler.log
```

Inspect DLQ:

```bash
kafka-console-consumer.sh --bootstrap-server 10.0.0.10:9092 \
  --topic document-upload-dlq --from-beginning
```

Do not blindly republish raw DLQ messages. Review the cause, then replay the embedded
`event` object to the upload topic after correcting the issue.

## 9. Production notes

- Scheduler re-enqueues all eligible files every 5 minutes. This is simple and self-healing
  but creates repeated Kafka traffic for files already present. If the folder contains
  millions of files, add a local state database/manifest or use filesystem events plus
  periodic reconciliation.
- A file changing during upload can still be problematic if its size remains unchanged.
  For high-integrity workflows, publish and verify SHA-256, or stage completed files via
  atomic rename into the watched folder.
- One consumer group can run multiple worker instances; Kafka assigns partitions among
  them. Do not create different consumer groups for the same destination unless duplicate
  processing is desired.
- Monitor Kafka consumer lag, DLQ volume, systemd restarts, MinIO errors, disk space, and
  scheduler duration.
