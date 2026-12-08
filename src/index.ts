import { TypedEventBus } from "./events/event-bus.ts";
import type { PaymentEventMap } from "./events/types.ts";
import { registerPaymentListeners } from "./listeners/payment-listeners.ts";

async function runSamplePipeline(): Promise<void> {
  const bus = new TypedEventBus<PaymentEventMap>();
  const unregister = registerPaymentListeners(bus);

  try {
    const now = new Date().toISOString();

    await bus.emitAsync("payment:initiated", {
      paymentId: "pay_001",
      orderId: "ord_1001",
      amount: 4999,
      currency: "INR",
      timestamp: now,
    });

    await bus.emitAsync("payment:authorized", {
      paymentId: "pay_001",
      provider: "stripe",
      authorizedAt: new Date().toISOString(),
    });

    await bus.emitAsync("payment:captured", {
      paymentId: "pay_001",
      amount: 4999,
      currency: "INR",
      capturedAt: new Date().toISOString(),
    });

    await bus.emitAsync("payment:initiated", {
      paymentId: "pay_002",
      orderId: "ord_1002",
      amount: 1299,
      currency: "INR",
      timestamp: new Date().toISOString(),
    });

    await bus.emitAsync("payment:failed", {
      paymentId: "pay_002",
      reason: "Insufficient funds",
      retryable: true,
      failedAt: new Date().toISOString(),
    });
  } finally {
    unregister();
  }
}

await runSamplePipeline();
