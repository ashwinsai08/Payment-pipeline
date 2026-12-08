export type AppRole = "all" | "api" | "relay" | "consumers" | "webhook";

export interface AppConfig {
  role: AppRole;
  port: number;
  database: {
    host: string;
    port: number;
    username: string;
    password: string;
    name: string;
    synchronize: boolean;
  };
  kafka: {
    brokers: string[];
    clientId: string;
    partitions: number;
    replicationFactor: number;
  };
  outbox: {
    pollIntervalMs: number;
    batchSize: number;
  };
  retry: {
    delaysMs: [number, number, number];
  };
  webhook: {
    defaultSecret: string;
    timeoutMs: number;
  };
  metrics: {
    lagPollMs: number;
  };
}

function parseIntOrDefault(value: string | undefined, fallback: number): number {
  if (!value) {
    return fallback;
  }
  const parsed = Number.parseInt(value, 10);
  return Number.isNaN(parsed) ? fallback : parsed;
}

export default (): AppConfig => ({
  role: (process.env.APP_ROLE as AppRole) || "all",
  port: parseIntOrDefault(process.env.PORT, 3000),
  database: {
    host: process.env.DB_HOST || "localhost",
    port: parseIntOrDefault(process.env.DB_PORT, 5432),
    username: process.env.DB_USER || "postgres",
    password: process.env.DB_PASSWORD || "postgres",
    name: process.env.DB_NAME || "payment_pipeline",
    synchronize: process.env.DB_SYNCHRONIZE !== "false",
  },
  kafka: {
    brokers: (process.env.KAFKA_BROKERS || "localhost:9092")
      .split(",")
      .map((b) => b.trim())
      .filter(Boolean),
    clientId: process.env.KAFKA_CLIENT_ID || "payment-pipeline",
    partitions: parseIntOrDefault(process.env.KAFKA_TOPIC_PARTITIONS, 3),
    replicationFactor: parseIntOrDefault(
      process.env.KAFKA_REPLICATION_FACTOR,
      1,
    ),
  },
  outbox: {
    pollIntervalMs: parseIntOrDefault(process.env.OUTBOX_POLL_INTERVAL_MS, 500),
    batchSize: parseIntOrDefault(process.env.OUTBOX_BATCH_SIZE, 50),
  },
  retry: {
    delaysMs: [
      parseIntOrDefault(process.env.RETRY_DELAY_1_MS, 5000),
      parseIntOrDefault(process.env.RETRY_DELAY_2_MS, 30000),
      parseIntOrDefault(process.env.RETRY_DELAY_3_MS, 120000),
    ],
  },
  webhook: {
    defaultSecret:
      process.env.WEBHOOK_DEFAULT_SECRET || "dev-webhook-signing-secret",
    timeoutMs: parseIntOrDefault(process.env.WEBHOOK_TIMEOUT_MS, 5000),
  },
  metrics: {
    lagPollMs: parseIntOrDefault(process.env.METRICS_LAG_POLL_MS, 5000),
  },
});
