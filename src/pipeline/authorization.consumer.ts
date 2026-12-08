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
  type PaymentFailedPayload,
  type PaymentInitiatedPayload,
  RETRY_HEADERS,
  TOPICS,
} from "../events/contracts";
import { KafkaService } from "../kafka/kafka.service";
import { MetricsService } from "../observability/metrics.service";
import { startManualCommitConsumer } from "./consumer-runner";
import { PermanentProcessingError, TransientProcessingError } from "./errors";
import { IdempotencyService } from "./idempotency.service";
import { RetryRouterService } from "./retry-router.service";

@Injectable()
export class AuthorizationConsumer implements OnModuleInit {
  private readonly logger = new Logger(AuthorizationConsumer.name);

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
      groupId: CONSUMER_GROUPS.AUTHORIZATION,
      topics: [TOPICS.PAYMENT_INITIATED],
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

    let envelope: PaymentEventEnvelope<PaymentInitiatedPayload>;
    try {
      envelope = JSON.parse(rawValue) as PaymentEventEnvelope<PaymentInitiatedPayload>;
    } catch (parseErr) {
      await this.retryRouter.routeFailure({
        originalTopic: payload.topic,
        originalGroup: CONSUMER_GROUPS.AUTHORIZATION,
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
        CONSUMER_GROUPS.AUTHORIZATION,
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

          if (envelope.payload.simulateFailure === "transient") {
            throw new TransientProcessingError(
              "Simulated transient gateway timeout during authorization",
            );
          }

          const eventId = randomUUID();
          const occurredAt = new Date().toISOString();

          if (envelope.payload.simulateFailure === "permanent") {
            payment.status = PaymentStatus.FAILED;
            payment.failureReason = "Card declined by issuer";
            await manager.save(Payment, payment);

            const failedEnvelope: PaymentEventEnvelope<PaymentFailedPayload> = {
              eventId,
              eventType: TOPICS.PAYMENT_FAILED,
              paymentId: payment.id,
              accountId: payment.accountId,
              idempotencyKey: payment.idempotencyKey,
              correlationId: envelope.correlationId,
              occurredAt,
              payload: {
                amount: payment.amount,
                currency: payment.currency,
                reason: payment.failureReason,
                retryable: false,
              },
            };

            await manager.save(
              OutboxEvent,
              manager.create(OutboxEvent, {
                id: eventId,
                aggregateType: "Payment",
                aggregateId: payment.id,
                partitionKey: payment.accountId,
                topic: TOPICS.PAYMENT_FAILED,
                eventType: TOPICS.PAYMENT_FAILED,
                payload: failedEnvelope as unknown as Record<string, unknown>,
                headers: {
                  [RETRY_HEADERS.CORRELATION_ID]: envelope.correlationId,
                },
                status: OutboxStatus.PENDING,
                attempts: 0,
                lastError: null,
                publishedAt: null,
              }),
            );

            return PaymentStatus.FAILED;
          }

          const providerRef = `auth_${randomUUID().slice(0, 8)}`;
          payment.status = PaymentStatus.AUTHORIZED;
          payment.providerRef = providerRef;
          await manager.save(Payment, payment);

          const authorizedEnvelope: PaymentEventEnvelope<PaymentAuthorizedPayload> =
            {
              eventId,
              eventType: TOPICS.PAYMENT_AUTHORIZED,
              paymentId: payment.id,
              accountId: payment.accountId,
              idempotencyKey: payment.idempotencyKey,
              correlationId: envelope.correlationId,
              occurredAt,
              payload: {
                amount: payment.amount,
                currency: payment.currency,
                providerRef,
                simulateFailure: "none",
              },
            };

          await manager.save(
            OutboxEvent,
            manager.create(OutboxEvent, {
              id: eventId,
              aggregateType: "Payment",
              aggregateId: payment.id,
              partitionKey: payment.accountId,
              topic: TOPICS.PAYMENT_AUTHORIZED,
              eventType: TOPICS.PAYMENT_AUTHORIZED,
              payload: authorizedEnvelope as unknown as Record<string, unknown>,
              headers: {
                [RETRY_HEADERS.CORRELATION_ID]: envelope.correlationId,
              },
              status: OutboxStatus.PENDING,
              attempts: 0,
              lastError: null,
              publishedAt: null,
            }),
          );

          return PaymentStatus.AUTHORIZED;
        },
      );

      if (!outcome.executed) {
        this.logger.debug(
          `Skipped duplicate event ${envelope.eventId} in ${CONSUMER_GROUPS.AUTHORIZATION}`,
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
        originalGroup: CONSUMER_GROUPS.AUTHORIZATION,
        partitionKey,
        rawValue,
        headers: payload.message.headers,
        error,
      });
    }
  }
}
