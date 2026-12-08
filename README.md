# Payment-pipeline

A clean, minimal TypeScript & Node.js starter setup for a strongly-typed Event Bus / `EventEmitter` listener architecture.

## Project Structure

```text
Payment-pipeline/
├── src/
│   ├── events/
│   │   ├── event-bus.ts           # TypedEventBus wrapper over node:events EventEmitter
│   │   └── types.ts               # EventMap base types and PaymentEventMap payloads
│   ├── listeners/
│   │   └── payment-listeners.ts   # Modular listener registration & teardown
│   └── index.ts                   # Runnable sample payment lifecycle pipeline
├── tests/
│   └── event-bus.test.ts          # Unit tests using node:test & node:assert/strict
├── .gitignore
├── package.json
└── tsconfig.json
```

## Prerequisites

- **Node.js `>= 22.18.0`** (uses native TypeScript execution for `dev`/`test` and `node:test`)
- **npm**

## Getting Started

1. Install dev dependencies (`typescript`, `@types/node`):

   ```bash
   npm install
   ```

2. Run in watch mode during development:

   ```bash
   npm run dev
   ```

3. Run typechecking, build, and tests:

   ```bash
   npm run typecheck
   npm run build
   npm test
   ```

4. Run the compiled JavaScript output:

   ```bash
   npm start
   ```

## Adding New Events & Listeners

1. **Define the event payload** in `src/events/types.ts` by adding an entry to `PaymentEventMap` (or defining your own `EventMap` interface):

   ```ts
   export interface PaymentRefundedEvent {
     paymentId: string;
     amount: number;
     refundedAt: string;
   }

   export interface PaymentEventMap extends EventMap {
     // existing events...
     "payment:refunded": PaymentRefundedEvent;
   }
   ```

2. **Register a listener** in `src/listeners/payment-listeners.ts`:

   ```ts
   bus.on("payment:refunded", (event) => {
     console.log(`Refunded ${event.amount} for payment ${event.paymentId}`);
   });
   ```

3. **Emit the event** synchronously (`bus.emit`) or await all async listeners (`await bus.emitAsync`):

   ```ts
   await bus.emitAsync("payment:refunded", {
     paymentId: "pay_001",
     amount: 4999,
     refundedAt: new Date().toISOString(),
   });
   ```
