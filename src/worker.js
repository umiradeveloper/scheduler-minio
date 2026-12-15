
import fs from 'node:fs/promises';
import path from 'node:path';

import { config } from './config.js';
import { createConsumer } from './kafka.js';
import { createMinioClient, uploadFile } from './minio.js';
import { logger } from './logger.js';

const consumer = createConsumer();
const minioClient = createMinioClient();

function validateMessage(data) {
  if (
    !data ||
    typeof data.filePath !== 'string' ||
    typeof data.fileName !== 'string' ||
    typeof data.objectName !== 'string'
  ) {
    throw new Error('Invalid Kafka message');
  }

  // Hanya file langsung di source directory.
  if (
    path.basename(data.fileName) !== data.fileName ||
    data.fileName.includes('/') ||
    data.fileName.includes('\\')
  ) {
    throw new Error('Invalid file name');
  }

  const expectedPath = path.join(
    config.sourceDir,
    data.fileName
  );

  if (path.resolve(data.filePath) !== expectedPath) {
    throw new Error('File path outside source directory');
  }

  const expectedObject =
    `${config.minioBaseFolder}/${data.fileName}`;

  if (data.objectName !== expectedObject) {
    throw new Error('Invalid MinIO object name');
  }

  return data;
}

async function processMessage(message) {
  const data = validateMessage(
    JSON.parse(message.value.toString())
  );

  const stat = await fs.stat(data.filePath);

  if (!stat.isFile()) {
    throw new Error('Source is not a regular file');
  }

  // Hindari upload file yang berubah setelah masuk antrean.
  if (
    stat.size !== data.size ||
    stat.mtimeMs !== data.modifiedAt
  ) {
    logger.warn(`File changed after scheduling: ${data.fileName}`);
    return;
  }

  const result = await uploadFile(
    minioClient,
    data.filePath,
    data.objectName
  );

  if (result.uploaded) {
    logger.info(`[UPLOAD] ${result.objectName}`);
  } else {
    logger.info(`[SKIP] ${result.objectName}`);
  }
}

async function shutdown() {
  logger.info('Shutting down Kafka worker...');

  try {
    await consumer.stop();
    await consumer.disconnect();
  } catch (error) {
    logger.error('Shutdown error:', error);
  }

  process.exit(0);
}

process.once('SIGINT', shutdown);
process.once('SIGTERM', shutdown);

async function main() {
  await consumer.connect();

  await consumer.subscribe({
    topic: config.kafkaTopic,
    fromBeginning: false,
  });

  logger.info(`Worker listening: ${config.kafkaTopic}`);

  await consumer.run({
  autoCommit: false,

  eachMessage: async ({ topic, partition, message }) => {
    logger.info(
      `[RECEIVED] Topic: ${topic}, Partition: ${partition}, Offset: ${message.offset}`
    );

    try {
      const data = JSON.parse(message.value.toString());

      logger.info(`[PROCESS] File: ${data.fileName}`);
      logger.info(`[PROCESS] Object: ${data.objectName}`);

      // Panggil fungsi upload MinIO di sini.
      await processUpload(data);

      logger.info(`[SUCCESS] Upload berhasil: ${data.fileName}`);

      await consumer.commitOffsets([{
        topic,
        partition,
        offset: (BigInt(message.offset) + 1n).toString(),
      }]);

    } catch (error) {
      logger.error(`[UPLOAD ERROR] ${error.stack || error.message}`);
      throw error;
    }
  },
});
}

main().catch(error => {
  logger.error('Worker failed:', error);
  process.exit(1);
});
