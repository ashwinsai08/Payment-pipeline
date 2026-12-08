export type EventMap = Record<string, unknown>;

export type EventListener<TPayload> = (payload: TPayload) => void | Promise<void>;

export type ErrorHandler<TEvents extends EventMap> = (
  error: unknown,
  event: keyof TEvents,
) => void;

export interface PaymentInitiatedEvent {
  paymentId: string;
  orderId: string;
  amount: number;
  currency: string;
  timestamp: string;
}

export interface PaymentAuthorizedEvent {
  paymentId: string;
  provider: string;
  authorizedAt: string;
}

export interface PaymentCapturedEvent {
  paymentId: string;
  amount: number;
  currency: string;
  capturedAt: string;
}

export interface PaymentFailedEvent {
  paymentId: string;
  reason: string;
  retryable: boolean;
  failedAt: string;
}

export interface PaymentEventMap extends EventMap {
  "payment:initiated": PaymentInitiatedEvent;
  "payment:authorized": PaymentAuthorizedEvent;
  "payment:captured": PaymentCapturedEvent;
  "payment:failed": PaymentFailedEvent;
}
