import {
  Column,
  CreateDateColumn,
  Entity,
  Index,
  PrimaryColumn,
} from "typeorm";

export enum DlqStatus {
  PENDING = "PENDING",
  REPLAYED = "REPLAYED",
}

@Entity({ name: "dlq_events" })
@Index("idx_dlq_status_created", ["status", "createdAt"])
export class DlqEvent {
  @PrimaryColumn("uuid")
  id!: string;

  @Column({ name: "original_topic", type: "varchar", length: 128 })
  originalTopic!: string;

  @Column({ name: "original_group", type: "varchar", length: 128, nullable: true })
  originalGroup!: string | null;

  @Column({ name: "partition_key", type: "varchar", length: 128 })
  partitionKey!: string;

  @Column({ name: "event_id", type: "varchar", length: 255, nullable: true })
  eventId!: string | null;

  @Column({ type: "jsonb" })
  payload!: Record<string, unknown>;

  @Column({ type: "jsonb", nullable: true })
  headers!: Record<string, string> | null;

  @Column({ name: "error_message", type: "text" })
  errorMessage!: string;

  @Column({ type: "integer", default: 0 })
  attempts!: number;

  @Column({
    type: "varchar",
    length: 32,
    default: DlqStatus.PENDING,
  })
  status!: DlqStatus;

  @Column({ name: "replayed_at", type: "timestamptz", nullable: true })
  replayedAt!: Date | null;

  @CreateDateColumn({ name: "created_at", type: "timestamptz" })
  createdAt!: Date;
}
