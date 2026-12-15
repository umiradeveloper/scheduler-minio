import 'dotenv/config';
import path from 'node:path';

const number = (key, fallback) => {
  const value = Number(process.env[key] ?? fallback);
  if (!Number.isFinite(value) || value < 0) throw new Error(`Invalid ${key}`);
  return value;
};
const bool = (key, fallback = false) =>
  String(process.env[key] ?? fallback).toLowerCase() === 'true';

export const config = {
  sourceDirectory: path.resolve(process.env.SOURCE_DIRECTORY ?? '/data/documents'),
  minScanAgeSeconds: number('MIN_SCAN_AGE_SECONDS', 30),

  kafkaBrokers: (process.env.KAFKA_BROKERS ?? '127.0.0.1:9092')
    .split(',').map(x => x.trim()).filter(Boolean),
  kafkaClientId: process.env.KAFKA_CLIENT_ID ?? 'minio-document-sync',
  kafkaTopic: process.env.KAFKA_TOPIC ?? 'document-upload',
  kafkaDlqTopic: process.env.KAFKA_DLQ_TOPIC ?? 'document-upload-dlq',
  kafkaGroupId: process.env.KAFKA_GROUP_ID ?? 'minio-upload-worker',
  kafkaSsl: bool('KAFKA_SSL'),
  kafkaSaslMechanism: process.env.KAFKA_SASL_MECHANISM || undefined,
  kafkaSaslUsername: process.env.KAFKA_SASL_USERNAME || undefined,
  kafkaSaslPassword: process.env.KAFKA_SASL_PASSWORD || undefined,

  minioEndpoint: process.env.MINIO_ENDPOINT,
  minioPort: number('MINIO_PORT', 443),
  minioUseSSL: bool('MINIO_USE_SSL', true),
  minioAccessKey: process.env.MINIO_ACCESS_KEY,
  minioSecretKey: process.env.MINIO_SECRET_KEY,
  minioBucket: process.env.MINIO_BUCKET ?? 'documents',
  minioRegion: process.env.MINIO_REGION ?? 'us-east-1',

  maxRetries: number('MAX_RETRIES', 5),
  retryBaseMs: number('RETRY_BASE_MS', 2000),
  retryMaxMs: number('RETRY_MAX_MS', 60000),
  minioRequestTimeoutMs: number('MINIO_REQUEST_TIMEOUT_MS', 300000),
  logLevel: process.env.LOG_LEVEL ?? 'info',
};

export function validateConfig({ requireSource = false } = {}) {
  if (!config.kafkaBrokers.length) throw new Error('KAFKA_BROKERS is required');
  if (!config.minioEndpoint || !config.minioAccessKey || !config.minioSecretKey) {
    throw new Error('MINIO_ENDPOINT, MINIO_ACCESS_KEY and MINIO_SECRET_KEY are required');
  }
  if (!config.kafkaTopic || !config.kafkaDlqTopic || !config.kafkaGroupId) {
    throw new Error('Kafka topic and group configuration are required');
  }
  if (requireSource) {
    // Check existence at runtime, after credentials and environment are loaded.
    return;
  }
}
