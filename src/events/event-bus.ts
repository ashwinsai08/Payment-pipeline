import { EventEmitter } from "node:events";
import type { ErrorHandler, EventListener, EventMap } from "./types.ts";

interface ListenerRecord<TPayload> {
  original: EventListener<TPayload>;
  wrapped: (payload: TPayload) => void;
  invoke: (payload: TPayload) => void | Promise<void>;
}

function isPromiseLike(value: unknown): value is PromiseLike<unknown> {
  return (
    typeof value === "object" &&
    value !== null &&
    "then" in value &&
    typeof (value as PromiseLike<unknown>).then === "function"
  );
}

/**
 * Strongly-typed event bus backed by Node's native EventEmitter.
 */
export class TypedEventBus<TEvents extends EventMap> {
  private readonly emitter = new EventEmitter();
  private readonly recordsByEvent = new Map<
    keyof TEvents,
    Set<ListenerRecord<unknown>>
  >();
  private readonly errorHandlers = new Set<ErrorHandler<TEvents>>();

  /**
   * Subscribes a listener to the specified event and returns an unsubscribe function.
   */
  on<K extends keyof TEvents>(
    event: K,
    listener: EventListener<TEvents[K]>,
  ): () => void {
    return this.addListener(event, listener, false);
  }

  /**
   * Subscribes a one-time listener that automatically unsubscribes on first invocation.
   */
  once<K extends keyof TEvents>(
    event: K,
    listener: EventListener<TEvents[K]>,
  ): () => void {
    return this.addListener(event, listener, true);
  }

  /**
   * Unsubscribes all registrations matching the given listener for an event.
   */
  off<K extends keyof TEvents>(
    event: K,
    listener: EventListener<TEvents[K]>,
  ): void {
    const records = this.recordsByEvent.get(event);
    if (!records) {
      return;
    }

    for (const record of [...records]) {
      if (record.original === listener) {
        this.removeRecord(event, record);
      }
    }
  }

  /**
   * Emits an event synchronously to all registered listeners.
   */
  emit<K extends keyof TEvents>(event: K, payload: TEvents[K]): boolean {
    return this.emitter.emit(String(event), payload);
  }

  /**
   * Emits an event and awaits all synchronous and asynchronous listeners.
   */
  async emitAsync<K extends keyof TEvents>(
    event: K,
    payload: TEvents[K],
  ): Promise<void> {
    const records = this.recordsByEvent.get(event);
    if (!records || records.size === 0) {
      return;
    }

    const snapshot = [...records];
    const results = await Promise.allSettled(
      snapshot.map((record) =>
        Promise.resolve().then(() => record.invoke(payload)),
      ),
    );

    const errors: unknown[] = [];
    for (const result of results) {
      if (result.status === "rejected") {
        errors.push(result.reason);
      }
    }

    if (errors.length === 0) {
      return;
    }

    if (this.errorHandlers.size > 0) {
      for (const error of errors) {
        this.notifyErrorHandlers(error, event);
      }
      return;
    }

    if (errors.length === 1) {
      throw errors[0];
    }

    throw new AggregateError(
      errors,
      `Multiple listeners failed for event "${String(event)}"`,
    );
  }

  /**
   * Registers an error handler for listener failures and returns an unsubscribe function.
   */
  onError(handler: ErrorHandler<TEvents>): () => void {
    this.errorHandlers.add(handler);
    return () => {
      this.errorHandlers.delete(handler);
    };
  }

  /**
   * Returns the number of active listeners for the specified event.
   */
  listenerCount<K extends keyof TEvents>(event: K): number {
    return this.emitter.listenerCount(String(event));
  }

  /**
   * Removes all listeners for a specific event, or for all events when omitted.
   */
  clear(event?: keyof TEvents): void {
    if (event !== undefined) {
      this.recordsByEvent.delete(event);
      this.emitter.removeAllListeners(String(event));
      return;
    }

    this.recordsByEvent.clear();
    this.emitter.removeAllListeners();
  }

  private addListener<K extends keyof TEvents>(
    event: K,
    listener: EventListener<TEvents[K]>,
    once: boolean,
  ): () => void {
    const records = this.getOrCreateRecordSet(event);

    const record: ListenerRecord<TEvents[K]> = {
      original: listener,
      invoke: (payload) => {
        if (once) {
          this.removeRecord(event, record as ListenerRecord<unknown>);
        }
        return listener(payload);
      },
      wrapped: (payload) => {
        try {
          const result = record.invoke(payload);
          if (isPromiseLike(result)) {
            result.then(undefined, (error: unknown) => {
              this.handleAsyncEmitError(error, event);
            });
          }
        } catch (error) {
          this.handleSyncEmitError(error, event);
        }
      },
    };

    const typedRecord = record as ListenerRecord<unknown>;
    records.add(typedRecord);
    this.emitter.on(String(event), typedRecord.wrapped);

    return () => {
      this.removeRecord(event, typedRecord);
    };
  }

  private getOrCreateRecordSet(
    event: keyof TEvents,
  ): Set<ListenerRecord<unknown>> {
    let records = this.recordsByEvent.get(event);
    if (!records) {
      records = new Set();
      this.recordsByEvent.set(event, records);
    }
    return records;
  }

  private removeRecord(
    event: keyof TEvents,
    record: ListenerRecord<unknown>,
  ): void {
    const records = this.recordsByEvent.get(event);
    if (!records || !records.delete(record)) {
      return;
    }

    this.emitter.off(String(event), record.wrapped);
    if (records.size === 0) {
      this.recordsByEvent.delete(event);
    }
  }

  private handleSyncEmitError(error: unknown, event: keyof TEvents): void {
    if (this.errorHandlers.size > 0) {
      this.notifyErrorHandlers(error, event);
      return;
    }
    throw error;
  }

  private handleAsyncEmitError(error: unknown, event: keyof TEvents): void {
    if (this.errorHandlers.size > 0) {
      this.notifyErrorHandlers(error, event);
      return;
    }
    queueMicrotask(() => {
      throw error;
    });
  }

  private notifyErrorHandlers(error: unknown, event: keyof TEvents): void {
    for (const handler of [...this.errorHandlers]) {
      handler(error, event);
    }
  }
}
