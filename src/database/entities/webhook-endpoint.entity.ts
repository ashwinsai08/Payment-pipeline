import {
  Column,
  CreateDateColumn,
  Entity,
  Index,
  PrimaryColumn,
} from "typeorm";

@Entity({ name: "webhook_endpoints" })
export class WebhookEndpoint {
  @PrimaryColumn("uuid")
  id!: string;

  @Index()
  @Column({ name: "account_id", type: "varchar", length: 128, nullable: true })
  accountId!: string | null;

  @Column({ type: "varchar", length: 1024 })
  url!: string;

  @Column({ type: "varchar", length: 255 })
  secret!: string;

  @Column({ type: "boolean", default: true })
  active!: boolean;

  @CreateDateColumn({ name: "created_at", type: "timestamptz" })
  createdAt!: Date;
}
