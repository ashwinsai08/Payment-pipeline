export const TOPICS = {
  PAYMENT_INITIATED: "payment.initiated",
  PAYMENT_AUTHORIZED: "payment.authorized",
  PAYMENT_SETTLED: "payment.settled",
  PAYMENT_FAILED: "payment.failed",
  PAYMENT_RETRY_5S: "payment.retry.5s",
  PAYMENT_RETRY_30S: "payment.retry.30s",
  PAYMENT_RETRY_2M: "payment.retry.2m",
  PAYMENT_DLQ: "payment.dlq",
} as const;

export type PipelineTopic = (typeof TOPICS)[keyof typeof TOPICS];

export const RETRY_TOPICS: readonly PipelineTopic[] = [
  TOPICS.PAYMENT_RETRY_5S,
  TOPICS.PAYMENT_RETRY_30S,
  TOPICS.PAYMENT_RETRY_2M,
] as const;

export const CONSUMER_GROUPS = {
  AUTHORIZATION: "payment-auth-group",
  SETTLEMENT: "payment-settlement-group",
  RETRY: "payment-retry-group",
  DLQ: "payment-dlq-group",
  WEBHOOK: "webhook-dispatcher-group",
} as const;

export const RETRY_HEADERS = {
  ORIGINAL_TOPIC: "x-original-topic",
  ORIGINAL_GROUP: "x-original-group",
  RETRY_COUNT: "x-retry-count",
  NEXT_RETRY_AT: "x-next-retry-at",
  LAST_ERROR: "x-last-error",
  CORRELATION_ID: "x-correlation-id",
  REPLAYED_FROM_DLQ: "x-replayed-from-dlq",
} as const;

export type FailureSimulationMode = "none" | "transient" | "permanent";

export interface PaymentInitiatedPayload {
  amount: number;
  currency: string;
  simulateFailure?: FailureSimulationMode;
}

export interface PaymentAuthorizedPayload {
  amount: number;
  currency: string;
  providerRef: string;
  simulateFailure?: FailureSimulationMode;
}

export interface PaymentSettledPayload {
  amount: number;
  currency: string;
  settledAt: string;
}

export interface PaymentFailedPayload {
  amount: number;
  currency: string;
  reason: string;
  retryable: boolean;
}

export interface PaymentEventEnvelope<TPayload = unknown> {
  eventId: string;
  eventType: PipelineTopic;
  paymentId: string;
  accountId: string;
  idempotencyKey: string;
  correlationId: string;
  occurredAt: string;
  payload: TPayload;
}
