import { randomUUID } from "node:crypto";
import { Injectable, Logger, OnModuleInit } from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import type { EachMessagePayload } from "kafkajs";
import {
  OutboxEvent,
  OutboxStatus,
  Payment,
  PaymentStatus,
} from "../database/entities";
import {
  CONSUMER_GROUPS,
  type PaymentAuthorizedPayload,
  type PaymentEventEnvelope,
  type PaymentSettledPayload,
  RETRY_HEADERS,
  TOPICS,
} from "../events/contracts";
import { KafkaService } from "../kafka/kafka.service";
import { MetricsService } from "../observability/metrics.service";
import { startManualCommitConsumer } from "./consumer-runner";
import { PermanentProcessingError } from "./errors";
import { IdempotencyService } from "./idempotency.service";
import { RetryRouterService } from "./retry-router.service";

@Injectable()
export class SettlementConsumer implements OnModuleInit {
  private readonly logger = new Logger(SettlementConsumer.name);

  constructor(
    private readonly configService: ConfigService,
    private readonly kafkaService: KafkaService,
    private readonly idempotencyService: IdempotencyService,
    private readonly retryRouter: RetryRouterService,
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
      groupId: CONSUMER_GROUPS.SETTLEMENT,
      topics: [TOPICS.PAYMENT_AUTHORIZED],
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

    let envelope: PaymentEventEnvelope<PaymentAuthorizedPayload>;
    try {
      envelope = JSON.parse(rawValue) as PaymentEventEnvelope<PaymentAuthorizedPayload>;
    } catch (parseErr) {
      await this.retryRouter.routeFailure({
        originalTopic: payload.topic,
        originalGroup: CONSUMER_GROUPS.SETTLEMENT,
        partitionKey,
        rawValue,
        headers: payload.message.headers,
        error: new PermanentProcessingError(
          `Invalid JSON payload: ${String(parseErr)}`,
        ),
      });
      return;
    }

    try {
      const outcome = await this.idempotencyService.runIdempotently(
        CONSUMER_GROUPS.SETTLEMENT,
        envelope.eventId,
        payload.topic,
        async (manager) => {
          const payment = await manager.findOne(Payment, {
            where: { id: envelope.paymentId },
          });
          if (!payment) {
            throw new PermanentProcessingError(
              `Payment ${envelope.paymentId} not found`,
            );
          }

          const eventId = randomUUID();
          const settledAt = new Date().toISOString();

          payment.status = PaymentStatus.SETTLED;
          await manager.save(Payment, payment);

          const settledEnvelope: PaymentEventEnvelope<PaymentSettledPayload> = {
            eventId,
            eventType: TOPICS.PAYMENT_SETTLED,
            paymentId: payment.id,
            accountId: payment.accountId,
            idempotencyKey: payment.idempotencyKey,
            correlationId: envelope.correlationId,
            occurredAt: settledAt,
            payload: {
              amount: payment.amount,
              currency: payment.currency,
              settledAt,
            },
          };

          await manager.save(
            OutboxEvent,
            manager.create(OutboxEvent, {
              id: eventId,
              aggregateType: "Payment",
              aggregateId: payment.id,
              partitionKey: payment.accountId,
              topic: TOPICS.PAYMENT_SETTLED,
              eventType: TOPICS.PAYMENT_SETTLED,
              payload: settledEnvelope as unknown as Record<string, unknown>,
              headers: {
                [RETRY_HEADERS.CORRELATION_ID]: envelope.correlationId,
              },
              status: OutboxStatus.PENDING,
              attempts: 0,
              lastError: null,
              publishedAt: null,
            }),
          );

          return PaymentStatus.SETTLED;
        },
      );

      if (!outcome.executed) {
        this.logger.debug(
          `Skipped duplicate event ${envelope.eventId} in ${CONSUMER_GROUPS.SETTLEMENT}`,
        );
        return;
      }

      if (outcome.result) {
        this.metricsService.paymentsTransitionedTotal.inc({
          status: outcome.result,
        });
      }
    } catch (error) {
      await this.retryRouter.routeFailure({
        originalTopic: payload.topic,
        originalGroup: CONSUMER_GROUPS.SETTLEMENT,
        partitionKey,
        rawValue,
        headers: payload.message.headers,
        error,
      });
    }
  }
}
