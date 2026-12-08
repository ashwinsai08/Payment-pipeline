import { Injectable, Logger } from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import type { IHeaders } from "kafkajs";
import type { AppConfig } from "../config/configuration";
import {
  type PipelineTopic,
  RETRY_HEADERS,
  RETRY_TOPICS,
  TOPICS,
} from "../events/contracts";
import { KafkaService } from "../kafka/kafka.service";
import { MetricsService } from "../observability/metrics.service";
import { PermanentProcessingError } from "./errors";

export type RetryDecision =
  | {
      action: "retry";
      targetTopic: PipelineTopic;
      nextAttempt: number;
      delayMs: number;
      nextRetryAt: string;
    }
  | {
      action: "dlq";
      targetTopic: typeof TOPICS.PAYMENT_DLQ;
      reason: string;
    };

export function decodeKafkaHeaders(
  headers?: IHeaders,
): Record<string, string> {
  const result: Record<string, string> = {};
  if (!headers) {
    return result;
  }
  for (const [key, value] of Object.entries(headers)) {
    if (value === undefined) {
      continue;
    }
    if (Array.isArray(value)) {
      const last = value[value.length - 1];
      if (last !== undefined) {
        result[key] = Buffer.isBuffer(last) ? last.toString("utf8") : String(last);
      }
      continue;
    }
    result[key] = Buffer.isBuffer(value) ? value.toString("utf8") : String(value);
  }
  return result;
}

@Injectable()
export class RetryRouterService {
  private readonly logger = new Logger(RetryRouterService.name);
  private readonly delaysMs: [number, number, number];

  constructor(
    private readonly kafkaService: KafkaService,
    private readonly metricsService: MetricsService,
    private readonly configService: ConfigService,
  ) {
    const retryCfg = this.configService.getOrThrow<AppConfig["retry"]>("retry");
    this.delaysMs = retryCfg.delaysMs;
  }

  resolveDecision(error: unknown, currentAttempt: number): RetryDecision {
    const reason = error instanceof Error ? error.message : String(error);

    if (
      error instanceof PermanentProcessingError ||
      currentAttempt >= RETRY_TOPICS.length
    ) {
      return {
        action: "dlq",
        targetTopic: TOPICS.PAYMENT_DLQ,
        reason,
      };
    }

    const targetTopic = RETRY_TOPICS[currentAttempt]!;
    const delayMs = this.delaysMs[currentAttempt] ?? this.delaysMs[2];
    const nextAttempt = currentAttempt + 1;
    const nextRetryAt = new Date(Date.now() + delayMs).toISOString();

    return {
      action: "retry",
      targetTopic,
      nextAttempt,
      delayMs,
      nextRetryAt,
    };
  }

  async routeFailure(params: {
    originalTopic: string;
    originalGroup: string;
    partitionKey: string;
    rawValue: string;
    headers?: IHeaders;
    error: unknown;
  }): Promise<RetryDecision> {
    const decoded = decodeKafkaHeaders(params.headers);
    const rootTopic = decoded[RETRY_HEADERS.ORIGINAL_TOPIC] || params.originalTopic;
    const parsedCount = Number.parseInt(
      decoded[RETRY_HEADERS.RETRY_COUNT] || "0",
      10,
    );
    const currentAttempt = Number.isNaN(parsedCount) ? 0 : parsedCount;

    const decision = this.resolveDecision(params.error, currentAttempt);

    if (decision.action === "retry") {
      await this.kafkaService.publish({
        topic: decision.targetTopic,
        key: params.partitionKey,
        value: params.rawValue,
        headers: {
          ...decoded,
          [RETRY_HEADERS.ORIGINAL_TOPIC]: rootTopic,
          [RETRY_HEADERS.ORIGINAL_GROUP]: params.originalGroup,
          [RETRY_HEADERS.RETRY_COUNT]: String(decision.nextAttempt),
          [RETRY_HEADERS.NEXT_RETRY_AT]: decision.nextRetryAt,
          [RETRY_HEADERS.LAST_ERROR]:
            params.error instanceof Error
              ? params.error.message
              : String(params.error),
        },
      });

      this.metricsService.kafkaRetriesTotal.inc({
        topic: decision.targetTopic,
        attempt: String(decision.nextAttempt),
      });

      this.logger.warn(
        `Routed message key=${params.partitionKey} from ${rootTopic} to ${decision.targetTopic} (attempt=${decision.nextAttempt})`,
      );
      return decision;
    }

    await this.kafkaService.publish({
      topic: TOPICS.PAYMENT_DLQ,
      key: params.partitionKey,
      value: params.rawValue,
      headers: {
        ...decoded,
        [RETRY_HEADERS.ORIGINAL_TOPIC]: rootTopic,
        [RETRY_HEADERS.ORIGINAL_GROUP]: params.originalGroup,
        [RETRY_HEADERS.RETRY_COUNT]: String(currentAttempt),
        [RETRY_HEADERS.LAST_ERROR]: decision.reason,
      },
    });

    this.logger.error(
      `Routed message key=${params.partitionKey} from ${rootTopic} to DLQ: ${decision.reason}`,
    );
    return decision;
  }
}
