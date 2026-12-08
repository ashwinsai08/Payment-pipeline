import {
  Column,
  CreateDateColumn,
  Entity,
  Index,
  PrimaryColumn,
} from "typeorm";

export enum OutboxStatus {
  PENDING = "PENDING",
  PUBLISHED = "PUBLISHED",
  FAILED = "FAILED",
}

@Entity({ name: "outbox_events" })
@Index("idx_outbox_status_created", ["status", "createdAt"])
export class OutboxEvent {
  @PrimaryColumn("uuid")
  id!: string;

  @Column({ name: "aggregate_type", type: "varchar", length: 64 })
  aggregateType!: string;

  @Column({ name: "aggregate_id", type: "uuid" })
  aggregateId!: string;

  @Column({ name: "partition_key", type: "varchar", length: 128 })
  partitionKey!: string;

  @Column({ type: "varchar", length: 128 })
  topic!: string;

  @Column({ name: "event_type", type: "varchar", length: 128 })
  eventType!: string;

  @Column({ type: "jsonb" })
  payload!: Record<string, unknown>;

  @Column({ type: "jsonb", nullable: true })
  headers!: Record<string, string> | null;

  @Column({
    type: "varchar",
    length: 32,
    default: OutboxStatus.PENDING,
  })
  status!: OutboxStatus;

  @Column({ type: "integer", default: 0 })
  attempts!: number;

  @Column({ name: "last_error", type: "text", nullable: true })
  lastError!: string | null;

  @Column({ name: "published_at", type: "timestamptz", nullable: true })
  publishedAt!: Date | null;

  @CreateDateColumn({ name: "created_at", type: "timestamptz" })
  createdAt!: Date;
}
