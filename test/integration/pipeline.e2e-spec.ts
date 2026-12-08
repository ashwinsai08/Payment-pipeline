import { randomUUID } from "node:crypto";
import { type INestApplication, ValidationPipe } from "@nestjs/common";
import { Test } from "@nestjs/testing";
import * as request from "supertest";
import { AppModule } from "../../src/app.module";
import { PaymentStatus } from "../../src/database/entities";

const describeIfIntegration =
  process.env.RUN_INTEGRATION === "true" ? describe : describe.skip;

async function waitFor<T>(
  fn: () => Promise<T>,
  predicate: (val: T) => boolean,
  timeoutMs = 20000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: T;
  while (Date.now() < deadline) {
    last = await fn();
    if (predicate(last)) {
      return last;
    }
    await new Promise((r) => setTimeout(r, 300));
  }
  return last!;
}

describeIfIntegration("Payment Pipeline Integration (Postgres + Kafka)", () => {
  let app: INestApplication;

  beforeAll(async () => {
    const moduleRef = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    app = moduleRef.createNestApplication({ rawBody: true });
    app.useGlobalPipes(
      new ValidationPipe({
        whitelist: true,
        forbidNonWhitelisted: true,
        transform: true,
      }),
    );
    await app.init();
  });

  afterAll(async () => {
    if (app) {
      await app.close();
    }
  });

  it("processes a payment end-to-end and deduplicates Idempotency-Key", async () => {
    const idempotencyKey = `e2e-${randomUUID()}`;
    const createRes = await request(app.getHttpServer())
      .post("/payments")
      .set("Idempotency-Key", idempotencyKey)
      .send({
        accountId: "acct_e2e_1",
        amount: 4500,
        currency: "INR",
      })
      .expect(202);

    const paymentId = createRes.body.payment.id as string;
    expect(createRes.body.deduplicated).toBe(false);

    const dupRes = await request(app.getHttpServer())
      .post("/payments")
      .set("Idempotency-Key", idempotencyKey)
      .send({
        accountId: "acct_e2e_1",
        amount: 4500,
        currency: "INR",
      })
      .expect(202);

    expect(dupRes.body.deduplicated).toBe(true);
    expect(dupRes.body.payment.id).toBe(paymentId);

    const settled = await waitFor(
      async () => {
        const res = await request(app.getHttpServer()).get(
          `/payments/${paymentId}`,
        );
        return res.body as { status: PaymentStatus };
      },
      (body) => body.status === PaymentStatus.SETTLED,
    );

    expect(settled.status).toBe(PaymentStatus.SETTLED);
  });
});
