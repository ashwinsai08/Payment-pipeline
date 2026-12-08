import { NotFoundException } from "@nestjs/common";
import type { Repository } from "typeorm";
import { DlqEvent, DlqStatus } from "../../src/database/entities";
import { RETRY_HEADERS, TOPICS } from "../../src/events/contracts";
import type { KafkaService } from "../../src/kafka/kafka.service";
import { DlqService } from "../../src/pipeline/dlq.service";

describe("DlqService", () => {
  const publish = jest.fn();
  const kafkaService = { publish } as unknown as KafkaService;

  beforeEach(() => {
    jest.clearAllMocks();
  });

  it("throws NotFoundException when replaying unknown DLQ id", async () => {
    const dlqRepo = {
      findOne: jest.fn().mockResolvedValue(null),
    } as unknown as Repository<DlqEvent>;

    const service = new DlqService(dlqRepo, kafkaService);
    await expect(service.replayById("missing")).rejects.toThrow(
      NotFoundException,
    );
  });

  it("replays a DLQ event back to its original topic and marks it REPLAYED", async () => {
    const record: DlqEvent = {
      id: "dlq_1",
      originalTopic: TOPICS.PAYMENT_INITIATED,
      originalGroup: "payment-auth-group",
      partitionKey: "acct_7",
      eventId: "evt_7",
      payload: {
        eventId: "evt_7",
        payload: { amount: 1500, currency: "INR", simulateFailure: "transient" },
      },
      headers: {
        [RETRY_HEADERS.RETRY_COUNT]: "3",
        [RETRY_HEADERS.CORRELATION_ID]: "corr_7",
      },
      errorMessage: "timeout",
      attempts: 3,
      status: DlqStatus.PENDING,
      replayedAt: null,
      createdAt: new Date(),
    };

    const dlqRepo = {
      findOne: jest.fn().mockResolvedValue(record),
      save: jest.fn(async (entity: DlqEvent) => entity),
    } as unknown as Repository<DlqEvent>;

    const service = new DlqService(dlqRepo, kafkaService);
    const updated = await service.replayById("dlq_1", {
      clearSimulatedFailure: true,
    });

    expect(publish).toHaveBeenCalledWith(
      expect.objectContaining({
        topic: TOPICS.PAYMENT_INITIATED,
        key: "acct_7",
        headers: expect.objectContaining({
          [RETRY_HEADERS.RETRY_COUNT]: "0",
          [RETRY_HEADERS.REPLAYED_FROM_DLQ]: "true",
          [RETRY_HEADERS.CORRELATION_ID]: "corr_7",
        }),
      }),
    );

    const publishedBody = JSON.parse(
      (publish.mock.calls[0]?.[0] as { value: string }).value,
    );
    expect(publishedBody.payload.simulateFailure).toBe("none");
    expect(updated.status).toBe(DlqStatus.REPLAYED);
    expect(updated.replayedAt).toBeInstanceOf(Date);
  });
});
