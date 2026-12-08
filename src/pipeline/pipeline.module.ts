import { Module } from "@nestjs/common";
import { AuthorizationConsumer } from "./authorization.consumer";
import { DlqConsumer } from "./dlq.consumer";
import { DlqController } from "./dlq.controller";
import { DlqService } from "./dlq.service";
import { IdempotencyService } from "./idempotency.service";
import { RetryConsumer } from "./retry.consumer";
import { RetryRouterService } from "./retry-router.service";
import { SettlementConsumer } from "./settlement.consumer";

@Module({
  controllers: [DlqController],
  providers: [
    IdempotencyService,
    RetryRouterService,
    AuthorizationConsumer,
    SettlementConsumer,
    RetryConsumer,
    DlqConsumer,
    DlqService,
  ],
  exports: [IdempotencyService, RetryRouterService, DlqService],
})
export class PipelineModule {}
