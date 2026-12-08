import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import {
  type Admin,
  type Consumer,
  type IHeaders,
  Kafka,
  logLevel,
  Partitioners,
  type Producer,
} from "kafkajs";
import type { AppConfig } from "../config/configuration";
import { CONSUMER_GROUPS, TOPICS } from "../events/contracts";

export interface KafkaPublishMessage {
  topic: string;
  key: string;
  value: string;
  headers?: Record<string, string>;
}

export interface ConsumerLagSample {
  groupId: string;
  topic: string;
  partition: number;
  lag: number;
}

@Injectable()
export class KafkaService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaService.name);
  private readonly kafka: Kafka;
  private readonly producer: Producer;
  private readonly admin: Admin;
  private readonly consumers: Consumer[] = [];
  private readonly kafkaConfig: AppConfig["kafka"];
  private connected = false;

  constructor(private readonly configService: ConfigService) {
    this.kafkaConfig = this.configService.getOrThrow<AppConfig["kafka"]>("kafka");
    this.kafka = new Kafka({
      clientId: this.kafkaConfig.clientId,
      brokers: this.kafkaConfig.brokers,
      logLevel: logLevel.WARN,
      retry: {
        initialRetryTime: 300,
        retries: 8,
      },
    });
    this.producer = this.kafka.producer({
      createPartitioner: Partitioners.DefaultPartitioner,
      idempotent: true,
      allowAutoTopicCreation: true,
    });
    this.admin = this.kafka.admin();
  }

  async onModuleInit(): Promise<void> {
    if (process.env.KAFKA_ENABLED === "false") {
      this.logger.log("KAFKA_ENABLED=false; skipping Kafka connection.");
      return;
    }

    await this.admin.connect();
    await this.ensureTopics();
    await this.producer.connect();
    this.connected = true;
    this.logger.log(
      `Connected to Kafka brokers [${this.kafkaConfig.brokers.join(", ")}]`,
    );
  }

  async onModuleDestroy(): Promise<void> {
    for (const consumer of this.consumers) {
      await consumer.disconnect().catch((err) => {
        this.logger.warn(`Error disconnecting consumer: ${String(err)}`);
      });
    }
    if (this.connected) {
      await this.producer.disconnect().catch(() => undefined);
      await this.admin.disconnect().catch(() => undefined);
      this.connected = false;
    }
  }

  async ensureTopics(): Promise<void> {
    const existing = new Set(await this.admin.listTopics());
    const missing = Object.values(TOPICS)
      .filter((topic) => !existing.has(topic))
      .map((topic) => ({
        topic,
        numPartitions: this.kafkaConfig.partitions,
        replicationFactor: this.kafkaConfig.replicationFactor,
      }));

    if (missing.length > 0) {
      await this.admin.createTopics({
        topics: missing,
        waitForLeaders: true,
      });
      this.logger.log(
        `Created Kafka topics: ${missing.map((t) => `${t.topic}(p=${t.numPartitions})`).join(", ")}`,
      );
    }
  }

  async publish(message: KafkaPublishMessage): Promise<void> {
    await this.publishBatch([message]);
  }

  async publishBatch(messages: KafkaPublishMessage[]): Promise<void> {
    if (messages.length === 0) {
      return;
    }

    const byTopic = new Map<
      string,
      Array<{ key: string; value: string; headers?: IHeaders }>
    >();
    for (const msg of messages) {
      const list = byTopic.get(msg.topic) ?? [];
      list.push({
        key: msg.key,
        value: msg.value,
        headers: msg.headers,
      });
      byTopic.set(msg.topic, list);
    }

    await this.producer.sendBatch({
      topicMessages: [...byTopic.entries()].map(([topic, topicMessages]) => ({
        topic,
        messages: topicMessages,
      })),
    });
  }

  async createConsumer(groupId: string): Promise<Consumer> {
    const consumer = this.kafka.consumer({
      groupId,
      sessionTimeout: 30000,
      heartbeatInterval: 3000,
    });
    await consumer.connect();
    this.consumers.push(consumer);
    return consumer;
  }

  async fetchConsumerGroupLags(): Promise<ConsumerLagSample[]> {
    if (!this.connected) {
      return [];
    }

    const groupTopics: Record<string, string[]> = {
      [CONSUMER_GROUPS.AUTHORIZATION]: [TOPICS.PAYMENT_INITIATED],
      [CONSUMER_GROUPS.SETTLEMENT]: [TOPICS.PAYMENT_AUTHORIZED],
      [CONSUMER_GROUPS.RETRY]: [
        TOPICS.PAYMENT_RETRY_5S,
        TOPICS.PAYMENT_RETRY_30S,
        TOPICS.PAYMENT_RETRY_2M,
      ],
      [CONSUMER_GROUPS.DLQ]: [TOPICS.PAYMENT_DLQ],
      [CONSUMER_GROUPS.WEBHOOK]: [
        TOPICS.PAYMENT_SETTLED,
        TOPICS.PAYMENT_FAILED,
      ],
    };

    const samples: ConsumerLagSample[] = [];
    const topicHighOffsets = new Map<string, Map<number, number>>();

    for (const topics of Object.values(groupTopics)) {
      for (const topic of topics) {
        if (topicHighOffsets.has(topic)) {
          continue;
        }
        try {
          const offsets = await this.admin.fetchTopicOffsets(topic);
          const map = new Map<number, number>();
          for (const entry of offsets) {
            map.set(entry.partition, Number.parseInt(entry.high, 10) || 0);
          }
          topicHighOffsets.set(topic, map);
        } catch {
          topicHighOffsets.set(topic, new Map());
        }
      }
    }

    for (const [groupId, topics] of Object.entries(groupTopics)) {
      try {
        const groupOffsets = await this.admin.fetchOffsets({
          groupId,
          topics,
        });
        for (const topicEntry of groupOffsets) {
          const highMap = topicHighOffsets.get(topicEntry.topic);
          if (!highMap) {
            continue;
          }
          for (const part of topicEntry.partitions) {
            const high = highMap.get(part.partition) ?? 0;
            const current = Number.parseInt(part.offset, 10);
            const committed = Number.isNaN(current) || current < 0 ? 0 : current;
            samples.push({
              groupId,
              topic: topicEntry.topic,
              partition: part.partition,
              lag: Math.max(0, high - committed),
            });
          }
        }
      } catch {
        // Group may not exist yet before first message is committed.
      }
    }

    return samples;
  }
}
