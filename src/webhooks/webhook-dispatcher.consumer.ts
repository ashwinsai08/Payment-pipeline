import { randomUUID } from "node:crypto";
import { Injectable, Logger, OnModuleInit } from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import { InjectRepository } from "@nestjs/typeorm";
import type { EachMessagePayload } from "kafkajs";
import { Repository } from "typeorm";
import type { AppConfig } from "../config/configuration";
import {
  WebhookDelivery,
  WebhookDeliveryStatus,
  WebhookEndpoint,
} from "../database/entities";
import {
  CONSUMER_GROUPS,
  type PaymentEventEnvelope,
  TOPICS,
} from "../events/contracts";
import { KafkaService } from "../kafka/kafka.service";
import { MetricsService } from "../observability/metrics.service";
import { startManualCommitConsumer } from "../pipeline/consumer-runner";
import {
  PermanentProcessingError,
  TransientProcessingError,
} from "../pipeline/errors";
import { IdempotencyService } from "../pipeline/idempotency.service";
import { RetryRouterService } from "../pipeline/retry-router.service";
import { signWebhookPayload } from "./webhook-signer";

@Injectable()
export class WebhookDispatcherConsumer implements OnModuleInit {
  private readonly logger = new Logger(WebhookDispatcherConsumer.name);
  private readonly timeoutMs: number;

  constructor(
    private readonly configService: ConfigService,
    private readonly kafkaService: KafkaService,
    private readonly idempotencyService: IdempotencyService,
    private readonly retryRouter: RetryRouterService,
    private readonly metricsService: MetricsService,
    @InjectRepository(WebhookEndpoint)
    private readonly endpointRepo: Repository<WebhookEndpoint>,
    @InjectRepository(WebhookDelivery)
    private readonly deliveryRepo: Repository<WebhookDelivery>,
  ) {
    const webhookCfg =
      this.configService.getOrThrow<AppConfig["webhook"]>("webhook");
    this.timeoutMs = webhookCfg.timeoutMs;
  }

  async onModuleInit(): Promise<void> {
    const role = this.configService.get<string>("role");
    if (
      process.env.KAFKA_ENABLED === "false" ||
      (role !== "all" && role !== "webhook")
    ) {
      return;
    }

    await startManualCommitConsumer({
      kafkaService: this.kafkaService,
      groupId: CONSUMER_GROUPS.WEBHOOK,
      topics: [TOPICS.PAYMENT_SETTLED, TOPICS.PAYMENT_FAILED],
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

    let envelope: PaymentEventEnvelope;
    try {
      envelope = JSON.parse(rawValue) as PaymentEventEnvelope;
    } catch (parseErr) {
      await this.retryRouter.routeFailure({
        originalTopic: payload.topic,
        originalGroup: CONSUMER_GROUPS.WEBHOOK,
        partitionKey,
        rawValue,
        headers: payload.message.headers,
        error: new PermanentProcessingError(
          `Invalid webhook JSON payload: ${String(parseErr)}`,
        ),
      });
      return;
    }

    try {
      const activeEndpoints = await this.endpointRepo.find({
        where: { active: true },
      });
      const matched = activeEndpoints.filter(
        (ep) => ep.accountId === null || ep.accountId === envelope.accountId,
      );

      if (matched.length === 0) {
        return;
      }

      const idempotencyResult = await this.idempotencyService.runIdempotently(
        CONSUMER_GROUPS.WEBHOOK,
        envelope.eventId,
        payload.topic,
        async () => {
          await this.dispatchToEndpoints(envelope, rawValue, matched);
        },
      );

      if (!idempotencyResult.executed) {
        this.logger.debug(
          `Skipped duplicate webhook dispatch for event ${envelope.eventId}`,
        );
      }
    } catch (error) {
      await this.retryRouter.routeFailure({
        originalTopic: payload.topic,
        originalGroup: CONSUMER_GROUPS.WEBHOOK,
        partitionKey,
        rawValue,
        headers: payload.message.headers,
        error,
      });
    }
  }

  private async dispatchToEndpoints(
    envelope: PaymentEventEnvelope,
    rawBody: string,
    endpoints: WebhookEndpoint[],
  ): Promise<void> {
    const timestampSeconds = Math.floor(Date.now() / 1000);

    for (const endpoint of endpoints) {
      const existingDelivery = await this.deliveryRepo.findOne({
        where: {
          endpointId: endpoint.id,
          eventId: envelope.eventId,
        },
      });
      if (existingDelivery?.status === WebhookDeliveryStatus.DELIVERED) {
        continue;
      }

      const delivery =
        existingDelivery ??
        this.deliveryRepo.create({
          id: randomUUID(),
          endpointId: endpoint.id,
          eventId: envelope.eventId,
          paymentId: envelope.paymentId,
          eventType: envelope.eventType,
          status: WebhookDeliveryStatus.PENDING,
          attempts: 0,
          lastStatusCode: null,
          lastError: null,
          deliveredAt: null,
        });

      const sigHeaders = signWebhookPayload(
        endpoint.secret,
        timestampSeconds,
        rawBody,
      );
      const stopTimer = this.metricsService.webhookDeliveryDuration.startTimer();

      try {
        const response = await fetch(endpoint.url, {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
            "X-Event-Id": envelope.eventId,
            "X-Event-Type": envelope.eventType,
            ...sigHeaders,
          },
          body: rawBody,
          signal: AbortSignal.timeout(this.timeoutMs),
        });

        delivery.attempts += 1;
        delivery.lastStatusCode = response.status;

        if (response.ok) {
          delivery.status = WebhookDeliveryStatus.DELIVERED;
          delivery.lastError = null;
          delivery.deliveredAt = new Date();
          await this.deliveryRepo.save(delivery);
          this.metricsService.webhookDeliveriesTotal.inc({
            status: WebhookDeliveryStatus.DELIVERED,
          });
          continue;
        }

        const errMsg = `Webhook endpoint ${endpoint.url} responded with HTTP ${response.status}`;
        delivery.status = WebhookDeliveryStatus.FAILED;
        delivery.lastError = errMsg;
        await this.deliveryRepo.save(delivery);
        this.metricsService.webhookDeliveriesTotal.inc({
          status: WebhookDeliveryStatus.FAILED,
        });

        if (response.status >= 500 || response.status === 429) {
          throw new TransientProcessingError(errMsg);
        }
        throw new PermanentProcessingError(errMsg);
      } catch (err) {
        if (
          !(err instanceof TransientProcessingError) &&
          !(err instanceof PermanentProcessingError)
        ) {
          delivery.attempts += 1;
          delivery.status = WebhookDeliveryStatus.FAILED;
          delivery.lastError = err instanceof Error ? err.message : String(err);
          await this.deliveryRepo.save(delivery);
          this.metricsService.webhookDeliveriesTotal.inc({
            status: WebhookDeliveryStatus.FAILED,
          });
          throw new TransientProcessingError(delivery.lastError);
        }
        throw err;
      } finally {
        stopTimer();
      }
    }
  }
}
