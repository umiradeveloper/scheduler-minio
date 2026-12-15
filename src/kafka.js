import { Kafka, logLevel } from 'kafkajs';
import { config } from './config.js';

export function createKafka() {
  const kafkaConfig = {
    clientId: config.kafkaClientId,
    brokers: config.kafkaBrokers,
    logLevel: logLevel.NOTHING,
    retry: { initialRetryTime: 300, retries: 8 },
    connectionTimeout: 10000,
    requestTimeout: 60000,
    ssl: config.kafkaSsl || undefined,
  };

  if (config.kafkaSaslMechanism) {
    kafkaConfig.sasl = {
      mechanism: config.kafkaSaslMechanism,
      username: config.kafkaSaslUsername,
      password: config.kafkaSaslPassword,
    };
  }
  return new Kafka(kafkaConfig);
}
