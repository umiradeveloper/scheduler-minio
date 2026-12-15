
import fs from 'node:fs/promises';
import path from 'node:path';

import { config } from './config.js';
import { createProducer } from './kafka.js';
import { logger } from './logger.js';

async function getFiles() {
  const entries = await fs.readdir(
    config.sourceDir,
    { withFileTypes: true }
  );

  const files = [];

  for (const entry of entries) {
    if (!entry.isFile()) continue;

    const filePath = path.join(
      config.sourceDir,
      entry.name
    );

    const stat = await fs.stat(filePath);

    files.push({
      filePath,
      fileName: entry.name,
      size: stat.size,
      modifiedAt: stat.mtimeMs,
    });
  }

  return files;
}

async function main() {
  const producer = createProducer();

  try {
    await producer.connect();

    const files = await getFiles();

    logger.info(`Found ${files.length} files`);

    for (
      let i = 0;
      i < files.length;
      i += config.schedulerBatchSize
    ) {
      const batch = files.slice(
        i,
        i + config.schedulerBatchSize
      );

      const messages = batch.map(file => {
        const objectName =
          `${config.minioBaseFolder}/${file.fileName}`;

        return {
          key: objectName,
          value: JSON.stringify({
            filePath: file.filePath,
            fileName: file.fileName,
            objectName,
            size: file.size,
            modifiedAt: file.modifiedAt,
          }),
        };
      });

      if (messages.length) {
        await producer.send({
          topic: config.kafkaTopic,
          messages,
        });

        logger.info(
          `Sent ${messages.length} messages to Kafka`
        );
      }
    }
  } finally {
    await producer.disconnect();
  }
}

main().catch(error => {
  logger.error('Scheduler failed:', error);
  process.exitCode = 1;
});
