import {
  Column,
  CreateDateColumn,
  Entity,
  Index,
  PrimaryColumn,
  UpdateDateColumn,
} from "typeorm";

export enum PaymentStatus {
  INITIATED = "INITIATED",
  AUTHORIZED = "AUTHORIZED",
  SETTLED = "SETTLED",
  FAILED = "FAILED",
}

@Entity({ name: "payments" })
export class Payment {
  @PrimaryColumn("uuid")
  id!: string;

  @Index()
  @Column({ name: "account_id", type: "varchar", length: 128 })
  accountId!: string;

  @Index({ unique: true })
  @Column({ name: "idempotency_key", type: "varchar", length: 255 })
  idempotencyKey!: string;

  @Column({ type: "integer" })
  amount!: number;

  @Column({ type: "varchar", length: 10 })
  currency!: string;

  @Column({
    type: "varchar",
    length: 32,
    default: PaymentStatus.INITIATED,
  })
  status!: PaymentStatus;

  @Column({ name: "provider_ref", type: "varchar", length: 128, nullable: true })
  providerRef!: string | null;

  @Column({ name: "failure_reason", type: "text", nullable: true })
  failureReason!: string | null;

  @CreateDateColumn({ name: "created_at", type: "timestamptz" })
  createdAt!: Date;

  @UpdateDateColumn({ name: "updated_at", type: "timestamptz" })
  updatedAt!: Date;
}
