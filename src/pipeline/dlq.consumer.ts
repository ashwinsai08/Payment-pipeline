import { randomUUID } from "node:crypto";
import { Injectable, Logger, OnModuleInit } from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import { InjectRepository } from "@nestjs/typeorm";
import type { EachMessagePayload } from "kafkajs";
import { Repository } from "typeorm";
import { DlqEvent, DlqStatus } from "../database/entities";
import { CONSUMER_GROUPS, RETRY_HEADERS, TOPICS } from "../events/contracts";
import { KafkaService } from "../kafka/kafka.service";
import { MetricsService } from "../observability/metrics.service";
import { startManualCommitConsumer } from "./consumer-runner";
import { decodeKafkaHeaders } from "./retry-router.service";

@Injectable()
export class DlqConsumer implements OnModuleInit {
  private readonly logger = new Logger(DlqConsumer.name);

  constructor(
    private readonly configService: ConfigService,
    private readonly kafkaService: KafkaService,
    @InjectRepository(DlqEvent)
    private readonly dlqRepo: Repository<DlqEvent>,
    private readonly metricsService: MetricsService,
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
      groupId: CONSUMER_GROUPS.DLQ,
      topics: [TOPICS.PAYMENT_DLQ],
      logger: this.logger,
      handler: (payload) => this.handleMessage(payload),
    });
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
    const originalGroup = headers[RETRY_HEADERS.ORIGINAL_GROUP] ?? null;
    const attempts =
      Number.parseInt(headers[RETRY_HEADERS.RETRY_COUNT] || "0", 10) || 0;
    const errorMessage =
      headers[RETRY_HEADERS.LAST_ERROR] || "Exhausted retries";

    let parsedPayload: Record<string, unknown>;
    let eventId: string | null = null;
    try {
      parsedPayload = JSON.parse(rawValue) as Record<string, unknown>;
      if (typeof parsedPayload.eventId === "string") {
        eventId = parsedPayload.eventId;
      }
    } catch {
      parsedPayload = { raw: rawValue };
    }

    await this.dlqRepo.save(
      this.dlqRepo.create({
        id: randomUUID(),
        originalTopic,
        originalGroup,
        partitionKey,
        eventId,
        payload: parsedPayload,
        headers,
        errorMessage,
        attempts,
        status: DlqStatus.PENDING,
        replayedAt: null,
      }),
    );

    this.metricsService.dlqEventsTotal.inc({ original_topic: originalTopic });
    this.logger.warn(
      `Stored DLQ record for topic=${originalTopic} key=${partitionKey} eventId=${eventId ?? "n/a"}`,
    );
  }
}
