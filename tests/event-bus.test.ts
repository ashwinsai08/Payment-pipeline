import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { TypedEventBus } from "../src/events/event-bus.ts";
import type { EventMap, PaymentEventMap } from "../src/events/types.ts";
import { registerPaymentListeners } from "../src/listeners/payment-listeners.ts";

interface TestEvents extends EventMap {
  "item:created": { id: string };
  "item:deleted": { id: string };
}

describe("TypedEventBus", () => {
  it("delivers typed payloads and stops after unsubscribe", () => {
    const bus = new TypedEventBus<TestEvents>();
    const received: string[] = [];

    const unsubscribe = bus.on("item:created", (payload) => {
      received.push(payload.id);
    });

    assert.equal(bus.listenerCount("item:created"), 1);
    assert.equal(bus.emit("item:created", { id: "a1" }), true);
    unsubscribe();
    assert.equal(bus.listenerCount("item:created"), 0);
    assert.equal(bus.emit("item:created", { id: "a2" }), false);

    assert.deepEqual(received, ["a1"]);
  });

  it("removes a registered listener via off()", () => {
    const bus = new TypedEventBus<TestEvents>();
    const received: string[] = [];
    const listener = (payload: { id: string }) => {
      received.push(payload.id);
    };

    bus.on("item:created", listener);
    bus.emit("item:created", { id: "first" });
    bus.off("item:created", listener);
    bus.emit("item:created", { id: "second" });

    assert.deepEqual(received, ["first"]);
    assert.equal(bus.listenerCount("item:created"), 0);
  });

  it("invokes once() listeners at most once", async () => {
    const bus = new TypedEventBus<TestEvents>();
    const received: string[] = [];

    bus.once("item:created", async (payload) => {
      await Promise.resolve();
      received.push(payload.id);
    });

    assert.equal(bus.listenerCount("item:created"), 1);
    await bus.emitAsync("item:created", { id: "only-once" });
    await bus.emitAsync("item:created", { id: "ignored" });

    assert.deepEqual(received, ["only-once"]);
    assert.equal(bus.listenerCount("item:created"), 0);
  });

  it("cancels a once() listener if unsubscribed before firing", () => {
    const bus = new TypedEventBus<TestEvents>();
    let called = false;

    const unsubscribe = bus.once("item:deleted", () => {
      called = true;
    });
    unsubscribe();

    bus.emit("item:deleted", { id: "d1" });
    assert.equal(called, false);
    assert.equal(bus.listenerCount("item:deleted"), 0);
  });

  it("routes emitAsync errors to registered onError handlers", async () => {
    const bus = new TypedEventBus<TestEvents>();
    const captured: Array<{ message: string; event: keyof TestEvents }> = [];

    bus.onError((error, event) => {
      captured.push({
        message: error instanceof Error ? error.message : String(error),
        event,
      });
    });

    bus.on("item:created", async () => {
      await Promise.resolve();
      throw new Error("boom");
    });

    await bus.emitAsync("item:created", { id: "err-1" });

    assert.deepEqual(captured, [{ message: "boom", event: "item:created" }]);
  });

  it("rejects emitAsync when a listener fails and no onError handler exists", async () => {
    const bus = new TypedEventBus<TestEvents>();

    bus.on("item:created", async () => {
      await Promise.resolve();
      throw new Error("unhandled failure");
    });

    await assert.rejects(
      bus.emitAsync("item:created", { id: "err-2" }),
      /unhandled failure/,
    );
  });

  it("clears listeners by event or globally", () => {
    const bus = new TypedEventBus<TestEvents>();
    bus.on("item:created", () => {});
    bus.on("item:deleted", () => {});

    bus.clear("item:created");
    assert.equal(bus.listenerCount("item:created"), 0);
    assert.equal(bus.listenerCount("item:deleted"), 1);

    bus.clear();
    assert.equal(bus.listenerCount("item:deleted"), 0);
  });
});

describe("registerPaymentListeners", () => {
  it("registers payment lifecycle listeners and cleans them up on teardown", async () => {
    const bus = new TypedEventBus<PaymentEventMap>();
    const unregister = registerPaymentListeners(bus);

    assert.equal(bus.listenerCount("payment:initiated"), 1);
    assert.equal(bus.listenerCount("payment:authorized"), 1);
    assert.equal(bus.listenerCount("payment:captured"), 1);
    assert.equal(bus.listenerCount("payment:failed"), 1);

    await bus.emitAsync("payment:initiated", {
      paymentId: "pay_test",
      orderId: "ord_test",
      amount: 1000,
      currency: "INR",
      timestamp: "2026-12-09T00:00:00.000Z",
    });

    unregister();

    assert.equal(bus.listenerCount("payment:initiated"), 0);
    assert.equal(bus.listenerCount("payment:authorized"), 0);
    assert.equal(bus.listenerCount("payment:captured"), 0);
    assert.equal(bus.listenerCount("payment:failed"), 0);
  });
});
