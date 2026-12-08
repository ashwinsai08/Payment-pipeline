import { ConfigService } from "@nestjs/config";
import type { DataSource, Repository } from "typeorm";
import { OutboxEvent, OutboxStatus } from "../../src/database/entities";
import type { KafkaService } from "../../src/kafka/kafka.service";
import type { MetricsService } from "../../src/observability/metrics.service";
import { OutboxRelayService } from "../../src/outbox/outbox-relay.service";

describe("OutboxRelayService", () => {
  const publishBatch = jest.fn();
  const incPublished = jest.fn();
  const setPending = jest.fn();

  const kafkaService = { publishBatch } as unknown as KafkaService;
  const metricsService = {
    outboxPublishedTotal: { inc: incPublished },
    outboxPendingGauge: { set: setPending },
  } as unknown as MetricsService;
  const configService = {
    get: () => "relay",
    getOrThrow: () => ({ pollIntervalMs: 500, batchSize: 10 }),
  } as unknown as ConfigService;

  beforeEach(() => {
    jest.clearAllMocks();
  });

  it("publishes pending events partitioned by accountId and marks them PUBLISHED", async () => {
    const pendingEvents: Partial<OutboxEvent>[] = [
      {
        id: "evt_1",
        topic: "payment.initiated",
        partitionKey: "acct_99",
        payload: { eventId: "evt_1" },
        headers: { "x-correlation-id": "corr_1" },
        attempts: 0,
      },
    ];

    const qb = {
      setLock: jest.fn().mockReturnThis(),
      setOnLocked: jest.fn().mockReturnThis(),
      where: jest.fn().mockReturnThis(),
      orderBy: jest.fn().mockReturnThis(),
      limit: jest.fn().mockReturnThis(),
      getMany: jest.fn().mockResolvedValue(pendingEvents),
    };
    const update = jest.fn().mockResolvedValue(undefined);
    const manager = {
      createQueryBuilder: jest.fn().mockReturnValue(qb),
      update,
    };
    const dataSource = {
      transaction: jest.fn(async (cb: (m: typeof manager) => Promise<number>) =>
        cb(manager),
      ),
    } as unknown as DataSource;
    const outboxRepo = {
      count: jest.fn().mockResolvedValue(0),
    } as unknown as Repository<OutboxEvent>;

    const relay = new OutboxRelayService(
      dataSource,
      outboxRepo,
      kafkaService,
      metricsService,
      configService,
    );

    const count = await relay.flushOnce();

    expect(count).toBe(1);
    expect(qb.setLock).toHaveBeenCalledWith("pessimistic_write");
    expect(qb.setOnLocked).toHaveBeenCalledWith("skip_locked");
    expect(publishBatch).toHaveBeenCalledWith([
      {
        topic: "payment.initiated",
        key: "acct_99",
        value: JSON.stringify({ eventId: "evt_1" }),
        headers: { "x-correlation-id": "corr_1" },
      },
    ]);
    expect(update).toHaveBeenCalledWith(
      OutboxEvent,
      { id: "evt_1" },
      expect.objectContaining({
        status: OutboxStatus.PUBLISHED,
        attempts: 1,
        lastError: null,
      }),
    );
    expect(incPublished).toHaveBeenCalledWith({ topic: "payment.initiated" });
    expect(setPending).toHaveBeenCalledWith(0);
  });

  it("records error and rethrows when Kafka publishBatch fails", async () => {
    publishBatch.mockRejectedValueOnce(new Error("broker unavailable"));

    const qb = {
      setLock: jest.fn().mockReturnThis(),
      setOnLocked: jest.fn().mockReturnThis(),
      where: jest.fn().mockReturnThis(),
      orderBy: jest.fn().mockReturnThis(),
      limit: jest.fn().mockReturnThis(),
      getMany: jest.fn().mockResolvedValue([
        {
          id: "evt_2",
          topic: "payment.initiated",
          partitionKey: "acct_1",
          payload: {},
          headers: null,
          attempts: 0,
        },
      ]),
    };
    const update = jest.fn().mockResolvedValue(undefined);
    const manager = {
      createQueryBuilder: jest.fn().mockReturnValue(qb),
      update,
    };
    const dataSource = {
      transaction: jest.fn(async (cb: (m: typeof manager) => Promise<number>) =>
        cb(manager),
      ),
    } as unknown as DataSource;
    const outboxRepo = {
      count: jest.fn().mockResolvedValue(1),
    } as unknown as Repository<OutboxEvent>;

    const relay = new OutboxRelayService(
      dataSource,
      outboxRepo,
      kafkaService,
      metricsService,
      configService,
    );

    await expect(relay.flushOnce()).rejects.toThrow("broker unavailable");
    expect(update).toHaveBeenCalledWith(
      OutboxEvent,
      { id: "evt_2" },
      { attempts: 1, lastError: "broker unavailable" },
    );
  });
});
