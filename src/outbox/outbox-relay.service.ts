import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import { InjectRepository } from "@nestjs/typeorm";
import { DataSource, Repository } from "typeorm";
import type { AppConfig } from "../config/configuration";
import { OutboxEvent, OutboxStatus } from "../database/entities";
import { KafkaService } from "../kafka/kafka.service";
import { MetricsService } from "../observability/metrics.service";

@Injectable()
export class OutboxRelayService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(OutboxRelayService.name);
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  private flushing = false;
  private readonly pollIntervalMs: number;
  private readonly batchSize: number;

  constructor(
    private readonly dataSource: DataSource,
    @InjectRepository(OutboxEvent)
    private readonly outboxRepo: Repository<OutboxEvent>,
    private readonly kafkaService: KafkaService,
    private readonly metricsService: MetricsService,
    private readonly configService: ConfigService,
  ) {
    const outboxCfg =
      this.configService.getOrThrow<AppConfig["outbox"]>("outbox");
    this.pollIntervalMs = outboxCfg.pollIntervalMs;
    this.batchSize = outboxCfg.batchSize;
  }

  onModuleInit(): void {
    const role = this.configService.get<string>("role");
    if (
      process.env.OUTBOX_RELAY_ENABLED === "false" ||
      (role !== "all" && role !== "relay")
    ) {
      return;
    }

    this.running = true;
    this.scheduleNextPoll();
    this.logger.log(
      `Outbox relay started (poll=${this.pollIntervalMs}ms, batch=${this.batchSize})`,
    );
  }

  onModuleDestroy(): void {
    this.running = false;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
  }

  private scheduleNextPoll(): void {
    if (!this.running) {
      return;
    }
    this.timer = setTimeout(async () => {
      try {
        await this.flushOnce();
      } catch (error) {
        this.logger.error(
          `Outbox poll failed: ${error instanceof Error ? error.message : String(error)}`,
        );
      } finally {
        this.scheduleNextPoll();
      }
    }, this.pollIntervalMs);
    this.timer.unref();
  }

  /**
   * Claims a batch of PENDING outbox events using FOR UPDATE SKIP LOCKED and publishes them to Kafka.
   */
  async flushOnce(): Promise<number> {
    if (this.flushing) {
      return 0;
    }
    this.flushing = true;

    try {
      const publishedCount = await this.dataSource.transaction(
        async (manager) => {
          const events = await manager
            .createQueryBuilder(OutboxEvent, "outbox")
            .setLock("pessimistic_write")
            .setOnLocked("skip_locked")
            .where("outbox.status = :status", { status: OutboxStatus.PENDING })
            .orderBy("outbox.createdAt", "ASC")
            .limit(this.batchSize)
            .getMany();

          if (events.length === 0) {
            return 0;
          }

          try {
            await this.kafkaService.publishBatch(
              events.map((event) => ({
                topic: event.topic,
                key: event.partitionKey,
                value: JSON.stringify(event.payload),
                headers: event.headers ?? undefined,
              })),
            );
          } catch (publishError) {
            const errMsg =
              publishError instanceof Error
                ? publishError.message
                : String(publishError);
            for (const event of events) {
              await manager.update(
                OutboxEvent,
                { id: event.id },
                {
                  attempts: event.attempts + 1,
                  lastError: errMsg,
                },
              );
            }
            throw publishError;
          }

          const now = new Date();
          for (const event of events) {
            await manager.update(
              OutboxEvent,
              { id: event.id },
              {
                status: OutboxStatus.PUBLISHED,
                publishedAt: now,
                attempts: event.attempts + 1,
                lastError: null,
              },
            );
            this.metricsService.outboxPublishedTotal.inc({ topic: event.topic });
          }

          return events.length;
        },
      );

      const pendingCount = await this.outboxRepo.count({
        where: { status: OutboxStatus.PENDING },
      });
      this.metricsService.outboxPendingGauge.set(pendingCount);

      return publishedCount;
    } finally {
      this.flushing = false;
    }
  }
}
