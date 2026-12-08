import { Module } from "@nestjs/common";
import { PipelineModule } from "../pipeline/pipeline.module";
import { WebhookDispatcherConsumer } from "./webhook-dispatcher.consumer";
import { WebhooksController } from "./webhooks.controller";

@Module({
  imports: [PipelineModule],
  controllers: [WebhooksController],
  providers: [WebhookDispatcherConsumer],
})
export class WebhooksModule {}
