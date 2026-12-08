import { BadRequestException } from "@nestjs/common";
import type { DataSource, Repository } from "typeorm";
import {
  OutboxEvent,
  OutboxStatus,
  Payment,
  PaymentStatus,
} from "../../src/database/entities";
import { TOPICS } from "../../src/events/contracts";
import type { MetricsService } from "../../src/observability/metrics.service";
import { PaymentsService } from "../../src/payments/payments.service";

describe("PaymentsService", () => {
  const incCreated = jest.fn();
  const incTransitioned = jest.fn();
  const metricsService = {
    paymentsCreatedTotal: { inc: incCreated },
    paymentsTransitionedTotal: { inc: incTransitioned },
  } as unknown as MetricsService;

  beforeEach(() => {
    jest.clearAllMocks();
  });

  it("rejects missing Idempotency-Key header", async () => {
    const service = new PaymentsService(
      {} as DataSource,
      {} as Repository<Payment>,
      metricsService,
    );

    await expect(
      service.createPayment({
        accountId: "acct_1",
        amount: 2500,
        currency: "INR",
      }),
    ).rejects.toThrow(BadRequestException);
  });

  it("returns deduplicated payment if Idempotency-Key already exists", async () => {
    const existing = {
      id: "pay_existing",
      accountId: "acct_1",
      idempotencyKey: "key-1",
      amount: 2500,
      currency: "INR",
      status: PaymentStatus.SETTLED,
    } as Payment;

    const paymentRepo = {
      findOne: jest.fn().mockResolvedValue(existing),
    } as unknown as Repository<Payment>;
    const transaction = jest.fn();
    const service = new PaymentsService(
      { transaction } as unknown as DataSource,
      paymentRepo,
      metricsService,
    );

    const res = await service.createPayment(
      { accountId: "acct_1", amount: 2500, currency: "INR" },
      "key-1",
    );

    expect(res).toEqual({ payment: existing, deduplicated: true });
    expect(transaction).not.toHaveBeenCalled();
  });

  it("writes payment and outbox event in a single transaction", async () => {
    const savedEntities: unknown[] = [];
    const manager = {
      create: jest.fn((_entity: unknown, data: unknown) => data),
      save: jest.fn(async (_entity: unknown, data: unknown) => {
        savedEntities.push(data);
        return data;
      }),
    };
    const dataSource = {
      transaction: jest.fn(async (cb: (m: typeof manager) => Promise<unknown>) =>
        cb(manager),
      ),
    } as unknown as DataSource;
    const paymentRepo = {
      findOne: jest.fn().mockResolvedValue(null),
    } as unknown as Repository<Payment>;

    const service = new PaymentsService(
      dataSource,
      paymentRepo,
      metricsService,
    );

    const res = await service.createPayment(
      { accountId: "acct_42", amount: 4999, currency: "inr" },
      "idem-42",
    );

    expect(res.deduplicated).toBe(false);
    expect(res.payment.currency).toBe("INR");
    expect(res.payment.status).toBe(PaymentStatus.INITIATED);
    expect(savedEntities).toHaveLength(2);
    expect(savedEntities[1]).toMatchObject({
      aggregateType: "Payment",
      partitionKey: "acct_42",
      topic: TOPICS.PAYMENT_INITIATED,
      status: OutboxStatus.PENDING,
    });
    expect(manager.save).toHaveBeenNthCalledWith(1, Payment, expect.anything());
    expect(manager.save).toHaveBeenNthCalledWith(
      2,
      OutboxEvent,
      expect.anything(),
    );
    expect(incCreated).toHaveBeenCalledTimes(1);
  });
});
