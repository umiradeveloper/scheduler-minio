import fs from 'node:fs/promises';
import path from 'node:path';
import { randomUUID } from 'node:crypto';
import { config, validateConfig } from './config.js';
import { createKafka } from './kafka.js';
import { log } from './logger.js';

async function* walk(directory) {
  const entries = await fs.readdir(directory, { withFileTypes: true });
  for (const entry of entries) {
    const fullPath = path.join(directory, entry.name);
    // Do not follow symlinks: avoids loops and escaping the configured source tree.
    if (entry.isSymbolicLink()) continue;
    if (entry.isDirectory()) yield* walk(fullPath);
    else if (entry.isFile()) yield fullPath;
  }
}

async function main() {
  validateConfig({ requireSource: true });
  const source = config.sourceDirectory;
  const sourceStat = await fs.stat(source);
  if (!sourceStat.isDirectory()) throw new Error(`Not a directory: ${source}`);

  const kafka = createKafka();
  const producer = kafka.producer({
    allowAutoTopicCreation: false,
    idempotent: true,
    maxInFlightRequests: 5,
  });

  let scanned = 0;
  let queued = 0;
  let tooNew = 0;

  try {
    await producer.connect();

    for await (const filePath of walk(source)) {
      try {
        const stat = await fs.stat(filePath);
        scanned += 1;

        // Do not enqueue files that are likely still being copied/written.
        if ((Date.now() - stat.mtimeMs) / 1000 < config.minScanAgeSeconds) {
          tooNew += 1;
          continue;
        }

        const objectName = path.relative(source, filePath).split(path.sep).join('/');
        const event = {
          eventId: randomUUID(),
          filePath,
          objectName,
          fileSize: stat.size,
          mtimeMs: Math.trunc(stat.mtimeMs),
          queuedAt: new Date().toISOString(),
        };

        await producer.send({
          topic: config.kafkaTopic,
          acks: -1,
          messages: [{
            key: objectName,
            value: JSON.stringify(event),
            headers: { eventId: event.eventId },
          }],
        });
        queued += 1;
      } catch (error) {
        log.error('scan_file_failed', { filePath, error: error.message });
      }
    }

    log.info('scan_completed', {
      source, scanned, queued, skippedTooNew: tooNew, topic: config.kafkaTopic,
    });
  } finally {
    await producer.disconnect().catch(() => {});
    await kafka.disconnect().catch(() => {});
  }
}

main().catch(error => {
  log.error('scheduler_failed', { error: error.stack ?? error.message });
  process.exitCode = 1;
});
