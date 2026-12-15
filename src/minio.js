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
    await client.statObject(config.minioBucket, objectName);
    return true;
  } catch (error) {
    const code = error?.code;
    const status = error?.statusCode;
    if (code === 'NoSuchKey' || code === 'NoSuchObject' ||
        code === 'NotFound' || status === 404) {
      return false;
    }
    // Auth, network, TLS, and server errors must never be interpreted as missing.
    throw error;
  }
}
