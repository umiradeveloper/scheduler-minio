
import * as Minio from 'minio';
import { config } from './config.js';

export function createMinioClient() {
  return new Minio.Client({
    endPoint: config.minioEndpoint,
    port: config.minioPort,
    useSSL: config.minioUseSSL,
    accessKey: config.minioAccessKey,
    secretKey: config.minioSecretKey,
    region: config.minioRegion,
  });
}

export async function objectExists(client, objectName) {
  try {
    await client.statObject(
      config.minioBucket,
      objectName
    );

    return true;
  } catch (error) {
    const code = error?.code;
    const status = error?.statusCode;

    if (
      code === 'NoSuchKey' ||
      code === 'NoSuchObject' ||
      code === 'NotFound' ||
      status === 404
    ) {
      return false;
    }

    throw error;
  }
}

export async function uploadFile(
  client,
  filePath,
  objectName
) {
  const exists = await objectExists(client, objectName);

  if (exists) {
    return {
      uploaded: false,
      objectName,
      status: 'SKIPPED',
    };
  }

  await client.fPutObject(
    config.minioBucket,
    objectName,
    filePath
  );

  // Pastikan objek benar-benar bisa dibaca.
  const verified = await objectExists(client, objectName);

  if (!verified) {
    throw new Error(`Upload verification failed: ${objectName}`);
  }

  return {
    uploaded: true,
    objectName,
    status: 'UPLOADED',
  };
}
