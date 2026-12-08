import type { DataSource } from "typeorm";
import { IdempotencyService } from "../../src/pipeline/idempotency.service";

describe("IdempotencyService", () => {
  function createMockDataSource(insertedRows: unknown[]): DataSource {
    const qb = {
      insert: jest.fn().mockReturnThis(),
      into: jest.fn().mockReturnThis(),
      values: jest.fn().mockReturnThis(),
      orIgnore: jest.fn().mockReturnThis(),
      returning: jest.fn().mockReturnThis(),
      execute: jest.fn().mockResolvedValue({ raw: insertedRows }),
    };

    const manager = {
      createQueryBuilder: jest.fn().mockReturnValue(qb),
    };

    return {
      transaction: jest.fn(async (cb: (mgr: typeof manager) => Promise<unknown>) =>
        cb(manager),
      ),
    } as unknown as DataSource;
  }

  it("executes work when event has not been processed before", async () => {
    const ds = createMockDataSource([{ id: "row_1" }]);
    const service = new IdempotencyService(ds);
    const work = jest.fn().mockResolvedValue("done");

    const outcome = await service.runIdempotently(
      "payment-auth-group",
      "evt_123",
      "payment.initiated",
      work,
    );

    expect(outcome).toEqual({ executed: true, result: "done" });
    expect(work).toHaveBeenCalledTimes(1);
  });

  it("skips work when processed_events insert conflicts", async () => {
    const ds = createMockDataSource([]);
    const service = new IdempotencyService(ds);
    const work = jest.fn().mockResolvedValue("should-not-run");

    const outcome = await service.runIdempotently(
      "payment-auth-group",
      "evt_123",
      "payment.initiated",
      work,
    );

    expect(outcome).toEqual({ executed: false });
    expect(work).not.toHaveBeenCalled();
  });
});
