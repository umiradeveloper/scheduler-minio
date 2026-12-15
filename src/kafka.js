
import { Kafka } from 'kafkajs';
import { config } from './config.js';

const kafkaOptions = {
  clientId: config.kafkaClientId,
  brokers: config.kafkaBrokers,
};

if (config.kafkaSaslEnabled) {
  kafkaOptions.sasl = {
    mechanism: config.kafkaSaslMechanism,
    username: config.kafkaSaslUsername,
    password: config.kafkaSaslPassword,
  };
}

export const kafka = new Kafka(kafkaOptions);

export function createProducer() {
  return kafka.producer({
    allowAutoTopicCreation: false,
  });
}

export function createConsumer() {
  return kafka.consumer({
    groupId: config.kafkaGroupId,
    allowAutoTopicCreation: false,
  });
}
