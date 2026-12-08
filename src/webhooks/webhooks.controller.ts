import { randomUUID } from "node:crypto";
import {
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  HttpStatus,
  Logger,
  Post,
  Query,
  type RawBodyRequest,
  Req,
  ServiceUnavailableException,
  UnauthorizedException,
} from "@nestjs/common";
import type { Request } from "express";
import { ConfigService } from "@nestjs/config";
import { InjectRepository } from "@nestjs/typeorm";
import { IsBoolean, IsOptional, IsString, IsUrl } from "class-validator";
import { Repository } from "typeorm";
import type { AppConfig } from "../config/configuration";
import { WebhookDelivery, WebhookEndpoint } from "../database/entities";
import { verifyWebhookSignature } from "./webhook-signer";

export class CreateWebhookEndpointDto {
  @IsUrl({ require_tld: false })
  url!: string;

  @IsOptional()
  @IsString()
  accountId?: string;

  @IsOptional()
  @IsString()
  secret?: string;

  @IsOptional()
  @IsBoolean()
  active?: boolean;
}

@Controller("webhooks")
export class WebhooksController {
  private readonly logger = new Logger(WebhooksController.name);
  private readonly defaultSecret: string;

  constructor(
    private readonly configService: ConfigService,
    @InjectRepository(WebhookEndpoint)
    private readonly endpointRepo: Repository<WebhookEndpoint>,
    @InjectRepository(WebhookDelivery)
    private readonly deliveryRepo: Repository<WebhookDelivery>,
  ) {
    this.defaultSecret =
      this.configService.getOrThrow<AppConfig["webhook"]>(
        "webhook",
      ).defaultSecret;
  }

  @Post("endpoints")
  async registerEndpoint(
    @Body() dto: CreateWebhookEndpointDto,
  ): Promise<WebhookEndpoint> {
    const endpoint = this.endpointRepo.create({
      id: randomUUID(),
      accountId: dto.accountId ?? null,
      url: dto.url,
      secret: dto.secret || this.defaultSecret,
      active: dto.active ?? true,
    });
    return this.endpointRepo.save(endpoint);
  }

  @Get("endpoints")
  async listEndpoints(): Promise<WebhookEndpoint[]> {
    return this.endpointRepo.find({ order: { createdAt: "DESC" } });
  }

  @Get("deliveries")
  async listDeliveries(
    @Query("paymentId") paymentId?: string,
  ): Promise<WebhookDelivery[]> {
    if (paymentId) {
      return this.deliveryRepo.find({
        where: { paymentId },
        order: { createdAt: "DESC" },
      });
    }
    return this.deliveryRepo.find({
      order: { createdAt: "DESC" },
      take: 100,
    });
  }

  /**
   * Built-in mock receiver for testing signed webhook deliveries & 503 retries locally.
   */
  @Post("mock-receiver")
  @HttpCode(HttpStatus.OK)
  mockReceiver(
    @Req() req: RawBodyRequest<Request>,
    @Body() body: Record<string, unknown>,
    @Headers("x-webhook-signature") signature?: string,
    @Query("fail") fail?: string,
  ): { received: boolean; eventId: unknown } {
    if (fail === "true") {
      throw new ServiceUnavailableException("Simulated downstream 503 failure");
    }

    if (!signature) {
      throw new UnauthorizedException("Missing X-Webhook-Signature header");
    }

    const rawBody = req.rawBody
      ? req.rawBody.toString("utf8")
      : JSON.stringify(body);
    const valid = verifyWebhookSignature({
      secret: this.defaultSecret,
      signatureHeader: signature,
      rawBody,
    });
    if (!valid) {
      throw new UnauthorizedException("Invalid webhook HMAC signature");
    }

    this.logger.log(
      `Mock webhook receiver verified event ${String(body.eventId)} (${String(body.eventType)})`,
    );
    return {
      received: true,
      eventId: body.eventId,
    };
  }
}
