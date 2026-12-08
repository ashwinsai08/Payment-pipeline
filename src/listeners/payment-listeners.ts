import type { TypedEventBus } from "../events/event-bus.ts";
import type { PaymentEventMap } from "../events/types.ts";

/**
 * Registers the starter payment pipeline event listeners and returns a teardown callback.
 */
export function registerPaymentListeners(
  bus: TypedEventBus<PaymentEventMap>,
): () => void {
  const unsubscribers = [
    bus.on("payment:initiated", (event) => {
      console.log(
        `[audit] Payment ${event.paymentId} initiated for order ${event.orderId} (${event.amount} ${event.currency})`,
      );
    }),

    bus.on("payment:authorized", (event) => {
      console.log(
        `[auth] Payment ${event.paymentId} authorized by ${event.provider} at ${event.authorizedAt}`,
      );
    }),

    bus.on("payment:captured", async (event) => {
      // Simulate async settlement / receipt dispatch work.
      await Promise.resolve();
      console.log(
        `[settlement] Payment ${event.paymentId} captured (${event.amount} ${event.currency}) at ${event.capturedAt}`,
      );
    }),

    bus.on("payment:failed", (event) => {
      const retryLabel = event.retryable ? "retryable" : "non-retryable";
      console.warn(
        `[alert] Payment ${event.paymentId} failed (${retryLabel}): ${event.reason}`,
      );
    }),

    bus.onError((error, event) => {
      const message = error instanceof Error ? error.message : String(error);
      console.error(
        `[error] Listener failure for "${String(event)}": ${message}`,
      );
    }),
  ];

  return () => {
    for (const unsubscribe of unsubscribers) {
      unsubscribe();
    }
  };
}
