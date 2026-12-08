import { Module } from "@nestjs/common";
import { ConfigModule } from "@nestjs/config";
import configuration from "./config/configuration";
import { DatabaseModule } from "./database/database.module";
import { KafkaModule } from "./kafka/kafka.module";
import { ObservabilityModule } from "./observability/observability.module";
import { OutboxModule } from "./outbox/outbox.module";
import { PaymentsModule } from "./payments/payments.module";
import { PipelineModule } from "./pipeline/pipeline.module";
import { WebhooksModule } from "./webhooks/webhooks.module";

@Module({
  imports: [
    ConfigModule.forRoot({
      isGlobal: true,
      load: [configuration],
    }),
    DatabaseModule,
    KafkaModule,
    ObservabilityModule,
    PaymentsModule,
    OutboxModule,
    PipelineModule,
    WebhooksModule,
  ],
})
export class AppModule {}
