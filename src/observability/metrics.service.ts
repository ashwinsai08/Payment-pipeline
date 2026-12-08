import {
  Injectable,
  OnModuleDestroy,
  OnModuleInit,
} from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import {
  collectDefaultMetrics,
  Counter,
  Gauge,
  Histogram,
  Registry,
} from "prom-client";
import type { AppConfig } from "../config/configuration";
import { KafkaService } from "../kafka/kafka.service";

@Injectable()
export class MetricsService implements OnModuleInit, OnModuleDestroy {
  readonly registry = new Registry();
  private lagTimer: NodeJS.Timeout | null = null;

  readonly paymentsCreatedTotal: Counter<string>;
  readonly paymentsTransitionedTotal: Counter<string>;
  readonly outboxPublishedTotal: Counter<string>;
  readonly outboxPendingGauge: Gauge<string>;
  readonly kafkaConsumerLagGauge: Gauge<string>;
  readonly kafkaRetriesTotal: Counter<string>;
  readonly dlqEventsTotal: Counter<string>;
  readonly webhookDeliveriesTotal: Counter<string>;
  readonly webhookDeliveryDuration: Histogram<string>;

  constructor(
    private readonly configService: ConfigService,
    private readonly kafkaService: KafkaService,
  ) {
    collectDefaultMetrics({ register: this.registry });

    this.paymentsCreatedTotal = new Counter({
      name: "payments_created_total",
      help: "Total number of payment requests created",
      registers: [this.registry],
    });

    this.paymentsTransitionedTotal = new Counter({
      name: "payments_transitioned_total",
      help: "Total payment state transitions",
      labelNames: ["status"],
      registers: [this.registry],
    });

    this.outboxPublishedTotal = new Counter({
      name: "outbox_published_total",
      help: "Total outbox events published to Kafka",
      labelNames: ["topic"],
      registers: [this.registry],
    });

    this.outboxPendingGauge = new Gauge({
      name: "outbox_pending_events",
      help: "Current number of pending outbox events",
      registers: [this.registry],
    });

    this.kafkaConsumerLagGauge = new Gauge({
      name: "payment_pipeline_consumer_lag_messages",
      help: "Kafka consumer lag in messages per group, topic, and partition",
      labelNames: ["group", "topic", "partition"],
      registers: [this.registry],
    });

    this.kafkaRetriesTotal = new Counter({
      name: "kafka_retries_total",
      help: "Total messages routed to Kafka retry topics",
      labelNames: ["topic", "attempt"],
      registers: [this.registry],
    });

    this.dlqEventsTotal = new Counter({
      name: "dlq_events_total",
      help: "Total events sent to the dead-letter queue",
      labelNames: ["original_topic"],
      registers: [this.registry],
    });

    this.webhookDeliveriesTotal = new Counter({
      name: "webhook_deliveries_total",
      help: "Total webhook delivery attempts by status",
      labelNames: ["status"],
      registers: [this.registry],
    });

    this.webhookDeliveryDuration = new Histogram({
      name: "webhook_delivery_duration_seconds",
      help: "Webhook HTTP delivery duration in seconds",
      buckets: [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
      registers: [this.registry],
    });
  }

  onModuleInit(): void {
    if (process.env.METRICS_POLL_ENABLED === "false") {
      return;
    }
    const metricsConfig =
      this.configService.getOrThrow<AppConfig["metrics"]>("metrics");
    this.lagTimer = setInterval(() => {
      void this.collectKafkaLag();
    }, metricsConfig.lagPollMs);
    this.lagTimer.unref();
  }

  onModuleDestroy(): void {
    if (this.lagTimer) {
      clearInterval(this.lagTimer);
      this.lagTimer = null;
    }
  }

  async collectKafkaLag(): Promise<void> {
    const samples = await this.kafkaService.fetchConsumerGroupLags();
    for (const sample of samples) {
      this.kafkaConsumerLagGauge.set(
        {
          group: sample.groupId,
          topic: sample.topic,
          partition: String(sample.partition),
        },
        sample.lag,
      );
    }
  }

  async getMetricsText(): Promise<string> {
    return this.registry.metrics();
  }
}
