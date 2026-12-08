import { Global, Module } from "@nestjs/common";
import { ConfigService } from "@nestjs/config";
import { TypeOrmModule } from "@nestjs/typeorm";
import type { AppConfig } from "../config/configuration";
import {
  DlqEvent,
  OutboxEvent,
  Payment,
  ProcessedEvent,
  WebhookDelivery,
  WebhookEndpoint,
} from "./entities";

export const ALL_ENTITIES = [
  Payment,
  OutboxEvent,
  ProcessedEvent,
  DlqEvent,
  WebhookEndpoint,
  WebhookDelivery,
];

@Global()
@Module({
  imports: [
    TypeOrmModule.forRootAsync({
      inject: [ConfigService],
      useFactory: (configService: ConfigService) => {
        const db = configService.getOrThrow<AppConfig["database"]>("database");
        return {
          type: "postgres" as const,
          host: db.host,
          port: db.port,
          username: db.username,
          password: db.password,
          database: db.name,
          entities: ALL_ENTITIES,
          synchronize: db.synchronize,
          logging: false,
        };
      },
    }),
    TypeOrmModule.forFeature(ALL_ENTITIES),
  ],
  exports: [TypeOrmModule],
})
export class DatabaseModule {}
