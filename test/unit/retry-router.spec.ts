import { ConfigService } from "@nestjs/config";
import { RETRY_HEADERS, TOPICS } from "../../src/events/contracts";
import type { KafkaService } from "../../src/kafka/kafka.service";
import type { MetricsService } from "../../src/observability/metrics.service";
import {
  PermanentProcessingError,
  TransientProcessingError,
} from "../../src/pipeline/errors";
import { RetryRouterService } from "../../src/pipeline/retry-router.service";

describe("RetryRouterService", () => {
  const publish = jest.fn();
  const incRetries = jest.fn();
  const kafkaService = { publish } as unknown as KafkaService;
  const metricsService = {
    kafkaRetriesTotal: { inc: incRetries },
  } as unknown as MetricsService;
  const configService = {
    getOrThrow: () => ({ delaysMs: [5000, 30000, 120000] }),
  } as unknown as ConfigService;

  let router: RetryRouterService;

  beforeEach(() => {
    jest.clearAllMocks();
    router = new RetryRouterService(kafkaService, metricsService, configService);
  });

  it("routes transient errors through exponential backoff retry topics", async () => {
    const d1 = await router.routeFailure({
      originalTopic: TOPICS.PAYMENT_INITIATED,
      originalGroup: "payment-auth-group",
      partitionKey: "acct_1",
      rawValue: '{"paymentId":"p1"}',
      error: new TransientProcessingError("gateway timeout"),
    });

    expect(d1.action).toBe("retry");
    if (d1.action === "retry") {
      expect(d1.targetTopic).toBe(TOPICS.PAYMENT_RETRY_5S);
      expect(d1.nextAttempt).toBe(1);
      expect(d1.delayMs).toBe(5000);
    }
    expect(publish).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: TOPICS.PAYMENT_RETRY_5S,
        key: "acct_1",
        headers: expect.objectContaining({
          [RETRY_HEADERS.ORIGINAL_TOPIC]: TOPICS.PAYMENT_INITIATED,
          [RETRY_HEADERS.RETRY_COUNT]: "1",
        }),
      }),
    );

    const d2 = router.resolveDecision(new TransientProcessingError("again"), 1);
    expect(d2).toMatchObject({
      action: "retry",
      targetTopic: TOPICS.PAYMENT_RETRY_30S,
      nextAttempt: 2,
      delayMs: 30000,
    });

    const d3 = router.resolveDecision(new TransientProcessingError("again"), 2);
    expect(d3).toMatchObject({
      action: "retry",
      targetTopic: TOPICS.PAYMENT_RETRY_2M,
      nextAttempt: 3,
      delayMs: 120000,
    });
  });

  it("routes directly to DLQ when retries are exhausted or error is permanent", async () => {
    const exhausted = await router.routeFailure({
      originalTopic: TOPICS.PAYMENT_INITIATED,
      originalGroup: "payment-auth-group",
      partitionKey: "acct_1",
      rawValue: '{"paymentId":"p1"}',
      headers: {
        [RETRY_HEADERS.ORIGINAL_TOPIC]: TOPICS.PAYMENT_INITIATED,
        [RETRY_HEADERS.RETRY_COUNT]: "3",
      },
      error: new TransientProcessingError("still failing"),
    });

    expect(exhausted).toEqual({
      action: "dlq",
      targetTopic: TOPICS.PAYMENT_DLQ,
      reason: "still failing",
    });

    const permanent = router.resolveDecision(
      new PermanentProcessingError("bad payload"),
      0,
    );
    expect(permanent).toEqual({
      action: "dlq",
      targetTopic: TOPICS.PAYMENT_DLQ,
      reason: "bad payload",
    });
  });
});
