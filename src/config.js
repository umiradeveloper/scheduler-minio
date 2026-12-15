
import 'dotenv/config';
import path from 'node:path';

function required(name) {
  const value = process.env[name];
  if (!value) throw new Error(`Missing environment variable: ${name}`);
  return value;
}

function bool(name, fallback = false) {
  const value = process.env[name];
  return value === undefined ? fallback : value.toLowerCase() === 'true';
}

export const config = {
  sourceDir: path.resolve(
    process.env.SOURCE_DIR || '/data/documents'
  ),

  minioEndpoint: required('MINIO_ENDPOINT'),
  minioPort: Number(process.env.MINIO_PORT || 443),
  minioUseSSL: bool('MINIO_USE_SSL', true),
  minioAccessKey: required('MINIO_ACCESS_KEY'),
  minioSecretKey: required('MINIO_SECRET_KEY'),
  minioRegion: process.env.MINIO_REGION || 'us-east-1',
  minioBucket: required('MINIO_BUCKET'),
  minioBaseFolder: (
    process.env.MINIO_BASE_FOLDER || 'uploads'
  ).replace(/^\/+|\/+$/g, ''),

  kafkaClientId: process.env.KAFKA_CLIENT_ID || 'minio-sync',
  kafkaBrokers: required('KAFKA_BROKERS')
    .split(',')
    .map(value => value.trim())
    .filter(Boolean),
  kafkaTopic: process.env.KAFKA_TOPIC || 'document-upload',
  kafkaGroupId: process.env.KAFKA_GROUP_ID || 'minio-upload-worker',

  kafkaSaslEnabled: bool('KAFKA_SASL_ENABLED'),
  kafkaSaslMechanism: (
    process.env.KAFKA_SASL_MECHANISM || 'plain'
  ).toLowerCase(),
  kafkaSaslUsername: process.env.KAFKA_SASL_USERNAME,
  kafkaSaslPassword: process.env.KAFKA_SASL_PASSWORD,

  schedulerBatchSize: Number(
    process.env.SCHEDULER_BATCH_SIZE || 100
  ),
};
