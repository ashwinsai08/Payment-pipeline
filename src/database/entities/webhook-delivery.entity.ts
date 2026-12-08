import {
  Column,
  CreateDateColumn,
  Entity,
  Index,
  PrimaryColumn,
  UpdateDateColumn,
} from "typeorm";

export enum WebhookDeliveryStatus {
  PENDING = "PENDING",
  DELIVERED = "DELIVERED",
  FAILED = "FAILED",
  DLQ = "DLQ",
}

@Entity({ name: "webhook_deliveries" })
@Index("idx_webhook_delivery_payment", ["paymentId"])
export class WebhookDelivery {
  @PrimaryColumn("uuid")
  id!: string;

  @Column({ name: "endpoint_id", type: "uuid" })
  endpointId!: string;

  @Column({ name: "event_id", type: "varchar", length: 255 })
  eventId!: string;

  @Column({ name: "payment_id", type: "uuid" })
  paymentId!: string;

  @Column({ name: "event_type", type: "varchar", length: 128 })
  eventType!: string;

  @Column({
    type: "varchar",
    length: 32,
    default: WebhookDeliveryStatus.PENDING,
  })
  status!: WebhookDeliveryStatus;

  @Column({ type: "integer", default: 0 })
  attempts!: number;

  @Column({ name: "last_status_code", type: "integer", nullable: true })
  lastStatusCode!: number | null;

  @Column({ name: "last_error", type: "text", nullable: true })
  lastError!: string | null;

  @Column({ name: "delivered_at", type: "timestamptz", nullable: true })
  deliveredAt!: Date | null;

  @CreateDateColumn({ name: "created_at", type: "timestamptz" })
  createdAt!: Date;

  @UpdateDateColumn({ name: "updated_at", type: "timestamptz" })
  updatedAt!: Date;
}
