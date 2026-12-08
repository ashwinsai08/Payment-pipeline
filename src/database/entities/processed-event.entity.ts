import {
  Column,
  CreateDateColumn,
  Entity,
  PrimaryColumn,
  Unique,
} from "typeorm";

@Entity({ name: "processed_events" })
@Unique("uq_processed_consumer_event", ["consumerGroup", "eventId"])
export class ProcessedEvent {
  @PrimaryColumn("uuid")
  id!: string;

  @Column({ name: "consumer_group", type: "varchar", length: 128 })
  consumerGroup!: string;

  @Column({ name: "event_id", type: "varchar", length: 255 })
  eventId!: string;

  @Column({ type: "varchar", length: 128 })
  topic!: string;

  @CreateDateColumn({ name: "processed_at", type: "timestamptz" })
  processedAt!: Date;
}
