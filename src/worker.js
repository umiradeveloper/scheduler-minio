
import fs from 'node:fs/promises';
import path from 'node:path';

import { config } from './config.js';
import { createConsumer } from './kafka.js';
import {
  createMinioClient,
  uploadFile,
  objectExists,
} from './minio.js';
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

  logger.info(`[PROCESS] ${data.fileName}`);

  // Cek apakah file lokal masih tersedia.
  let stat;

  try {
    stat = await fs.stat(data.filePath);
  } catch (error) {
    if (error.code === 'ENOENT') {
      // Jika file lokal sudah tidak ada, pastikan objek
      // memang sudah tersedia di MinIO.
      if (await objectExists(minioClient, data.objectName)) {
        logger.info(`[SKIP] Object already exists: ${data.objectName}`);
        return;
      }
    }

    throw error;
  }

  if (!stat.isFile()) {
    throw new Error('Source is not a regular file');
  }

  // Pastikan file tidak berubah sejak dijadwalkan.
  if (
    stat.size !== data.size ||
    stat.mtimeMs !== data.modifiedAt
  ) {
    logger.warn(`[STALE] File changed: ${data.fileName}`);
    return;
  }

  // Upload atau skip jika objek sudah tersedia.
  const result = await uploadFile(
    minioClient,
    data.filePath,
    data.objectName
  );

  // Verifikasi objek benar-benar tersedia.
  const verified = await objectExists(
    minioClient,
    data.objectName
  );

  if (!verified) {
    throw new Error(`MinIO verification failed: ${data.objectName}`);
  }

  logger.info(`[SUCCESS] MinIO verified: ${data.objectName}`);

  // Periksa kembali file sebelum menghapus.
  const currentStat = await fs.stat(data.filePath);

  if (
    currentStat.size !== data.size ||
    currentStat.mtimeMs !== data.modifiedAt
  ) {
    logger.warn(
      `[RETAIN] File changed during upload: ${data.fileName}`
    );
    return;
  }

  // Hapus hanya setelah objek terverifikasi.
  await fs.unlink(data.filePath);

  logger.info(`[DELETE] Local file removed: ${data.fileName}`);

  logger.info(
    result.uploaded
      ? `[UPLOAD] ${data.objectName}`
      : `[SKIP] ${data.objectName}`
  );
}

async function shutdown() {
  logger.info('Shutting down Kafka worker...');

  try {
    await consumer.stop();
    await consumer.disconnect();
  } catch (error) {
    logger.error(`Shutdown error: ${error.message}`);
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

    eachMessage: async ({
      topic,
      partition,
      message,
    }) => {
      logger.info(
        `[RECEIVED] ${topic} partition=${partition} offset=${message.offset}`
      );

      try {
        await processMessage(message);

        // Commit setelah pemrosesan selesai.
        await consumer.commitOffsets([
          {
            topic,
            partition,
            offset: (
              BigInt(message.offset) + 1n
            ).toString(),
          },
        ]);

        logger.info(`[COMMIT] Offset ${message.offset}`);
      } catch (error) {
        logger.error(
          `[PROCESS ERROR] ${error.stack || error.message}`
        );

        // Jangan commit jika proses gagal.
        throw error;
      }
    },
  });
}

main().catch(error => {
  logger.error(`Worker failed: ${error.stack || error.message}`);
  process.exit(1);
});
