import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import type { EachMessagePayload } from "kafkajs";
import {
  CONSUMER_GROUPS,
  RETRY_HEADERS,
  RETRY_TOPICS,
  TOPICS,
} from "../events/contracts";
import { KafkaService } from "../kafka/kafka.service";
import { startManualCommitConsumer } from "./consumer-runner";
import { decodeKafkaHeaders } from "./retry-router.service";

@Injectable()
export class RetryConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(RetryConsumer.name);
  private shuttingDown = false;

  constructor(
    private readonly configService: ConfigService,
    private readonly kafkaService: KafkaService,
  ) {}

  async onModuleInit(): Promise<void> {
    const role = this.configService.get<string>("role");
    if (
      process.env.KAFKA_ENABLED === "false" ||
      (role !== "all" && role !== "consumers")
    ) {
      return;
    }

    await startManualCommitConsumer({
      kafkaService: this.kafkaService,
      groupId: CONSUMER_GROUPS.RETRY,
      topics: [...RETRY_TOPICS],
      logger: this.logger,
      handler: (payload) => this.handleMessage(payload),
    });
  }

  onModuleDestroy(): void {
    this.shuttingDown = true;
  }

  async handleMessage(payload: EachMessagePayload): Promise<void> {
    const rawValue = payload.message.value?.toString("utf8");
    const partitionKey = payload.message.key?.toString("utf8") || "unknown";
    if (!rawValue) {
      return;
    }

    const headers = decodeKafkaHeaders(payload.message.headers);
    const originalTopic =
      headers[RETRY_HEADERS.ORIGINAL_TOPIC] || TOPICS.PAYMENT_INITIATED;
    const nextRetryAtIso = headers[RETRY_HEADERS.NEXT_RETRY_AT];

    if (nextRetryAtIso) {
      const waitMs = new Date(nextRetryAtIso).getTime() - Date.now();
      if (waitMs > 0 && !this.shuttingDown) {
        await new Promise<void>((resolve) => {
          const timer = setTimeout(resolve, waitMs);
          timer.unref();
        });
      }
    }

    if (this.shuttingDown) {
      return;
    }

    await this.kafkaService.publish({
      topic: originalTopic,
      key: partitionKey,
      value: rawValue,
      headers,
    });

    this.logger.log(
      `Re-dispatched retry message key=${partitionKey} from ${payload.topic} to ${originalTopic} (attempt=${headers[RETRY_HEADERS.RETRY_COUNT] || "1"})`,
    );
  }
}
