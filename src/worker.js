import fs from 'node:fs/promises';
import path from 'node:path';
import { config, validateConfig } from './config.js';
import { createKafka } from './kafka.js';
import { createMinioClient, objectExists } from './minio.js';
import { log } from './logger.js';

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

function retryDelay(attempt) {
  const ceiling = Math.min(config.retryMaxMs, config.retryBaseMs * (2 ** (attempt - 1)));
  return Math.floor(Math.random() * ceiling);
}

async function processDocument(minio, event) {
  if (!event?.filePath || !event?.objectName || !Number.isInteger(event.fileSize)) {
    throw new Error('Invalid event payload: expected filePath, objectName and integer fileSize');
  }

  const root = await fs.realpath(config.sourceDirectory);
  const actualPath = await fs.realpath(event.filePath);
  const relative = path.relative(root, actualPath);

  // Reject path traversal, symlinks outside the source folder, and non-files.
  if (relative.startsWith(`..${path.sep}`) || relative === '..' || path.isAbsolute(relative)) {
    throw new Error('Event file path is outside SOURCE_DIRECTORY');
  }
  const stat = await fs.stat(actualPath);
  if (!stat.isFile()) throw new Error('Source path is not a regular file');
  if (stat.size !== event.fileSize) {
    throw new Error(`File changed since scan: queued=${event.fileSize}, current=${stat.size}`);
  }

  // Ensure object key maps to this source-relative path; do not trust arbitrary Kafka keys.
  const expectedObjectName = relative.split(path.sep).join('/');
  if (event.objectName !== expectedObjectName) {
    throw new Error('objectName does not match filePath relative to SOURCE_DIRECTORY');
  }

  if (await objectExists(minio, event.objectName)) {
    log.info('document_skipped_exists', { objectName: event.objectName });
    return 'skipped';
  }

  await minio.fPutObject(
    config.minioBucket,
    event.objectName,
    actualPath,
    {
      'Content-Type': 'application/octet-stream',
      'x-amz-meta-source': 'linux-kafka-sync',
    },
  );

  const uploaded = await minio.statObject(config.minioBucket, event.objectName);
  if (uploaded.size !== stat.size) {
    throw new Error(`Uploaded size mismatch: local=${stat.size}, remote=${uploaded.size}`);
  }

  log.info('document_uploaded', {
    objectName: event.objectName,
    size: uploaded.size,
    etag: uploaded.etag,
  });
  return 'uploaded';
}

async function main() {
  validateConfig();
  const kafka = createKafka();
  const consumer = kafka.consumer({
    groupId: config.kafkaGroupId,
    sessionTimeout: 120000,
    rebalanceTimeout: 180000,
    heartbeatInterval: 3000,
    maxBytesPerPartition: 10485760,
  });
  const producer = kafka.producer({ allowAutoTopicCreation: false, idempotent: true });
  const minio = createMinioClient();

  let shuttingDown = false;
  const shutdown = async signal => {
    if (shuttingDown) return;
    shuttingDown = true;
    log.info('worker_shutdown', { signal });
    await consumer.stop().catch(() => {});
    await consumer.disconnect().catch(() => {});
    await producer.disconnect().catch(() => {});
    await kafka.disconnect().catch(() => {});
  };
  process.once('SIGTERM', () => shutdown('SIGTERM').then(() => process.exit(0)));
  process.once('SIGINT', () => shutdown('SIGINT').then(() => process.exit(0)));

  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: config.kafkaTopic, fromBeginning: false });

  log.info('worker_started', {
    topic: config.kafkaTopic,
    groupId: config.kafkaGroupId,
    bucket: config.minioBucket,
  });

  await consumer.run({
    autoCommit: false,
    partitionsConsumedConcurrently: 1,
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      let event;
      try {
        event = JSON.parse(message.value.toString('utf8'));
      } catch (error) {
        event = { invalidPayload: message.value.toString('utf8') };
        log.error('invalid_kafka_json', { topic, partition, offset: message.offset });
      }

      let completed = false;
      let lastError = null;

      for (let attempt = 1; attempt <= config.maxRetries; attempt += 1) {
        try {
          if (event.invalidPayload !== undefined) {
            throw new Error('Malformed JSON message');
          }
          const result = await processDocument(minio, event);
          // Commit only after skip/upload has completed successfully.
          await consumer.commitOffsets([{
            topic,
            partition,
            offset: (BigInt(message.offset) + 1n).toString(),
          }]);
          log.info('kafka_offset_committed', {
            topic, partition, offset: message.offset, result,
          });
          completed = true;
          break;
        } catch (error) {
          lastError = error;
          log.error('document_processing_failed', {
            attempt, maxRetries: config.maxRetries,
            objectName: event.objectName, error: error.message,
          });
          if (attempt < config.maxRetries) {
            await sleep(retryDelay(attempt));
            await heartbeat();
          }
        }
      }

      if (!completed) {
        try {
          await producer.send({
            topic: config.kafkaDlqTopic,
            acks: -1,
            messages: [{
              key: message.key?.toString() ?? null,
              value: JSON.stringify({
                failedAt: new Date().toISOString(),
                sourceTopic: topic,
                sourcePartition: partition,
                sourceOffset: message.offset,
                event,
                error: lastError?.message ?? 'Unknown processing error',
              }),
            }],
          });
          // Commit only after DLQ broker acknowledgement.
          await consumer.commitOffsets([{
            topic,
            partition,
            offset: (BigInt(message.offset) + 1n).toString(),
          }]);
          log.error('document_moved_to_dlq', {
            objectName: event.objectName, topic: config.kafkaDlqTopic,
          });
        } catch (dlqError) {
          log.error('dlq_publish_failed_offset_not_committed', {
            error: dlqError.message, topic, partition, offset: message.offset,
          });
          throw dlqError;
        }
      }
    },
  });
}

main().catch(error => {
  log.error('worker_fatal', { error: error.stack ?? error.message });
  process.exit(1);
});
