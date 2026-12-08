import { randomUUID } from "node:crypto";
import {
  BadRequestException,
  Injectable,
  NotFoundException,
} from "@nestjs/common";
import { InjectRepository } from "@nestjs/typeorm";
import { DataSource, QueryFailedError, Repository } from "typeorm";
import {
  OutboxEvent,
  OutboxStatus,
  Payment,
  PaymentStatus,
} from "../database/entities";
import {
  type PaymentEventEnvelope,
  type PaymentInitiatedPayload,
  RETRY_HEADERS,
  TOPICS,
} from "../events/contracts";
import { MetricsService } from "../observability/metrics.service";
import type { CreatePaymentDto } from "./dto/create-payment.dto";

@Injectable()
export class PaymentsService {
  constructor(
    private readonly dataSource: DataSource,
    @InjectRepository(Payment)
    private readonly paymentRepo: Repository<Payment>,
    private readonly metricsService: MetricsService,
  ) {}

  async createPayment(
    dto: CreatePaymentDto,
    idempotencyKey?: string,
  ): Promise<{ payment: Payment; deduplicated: boolean }> {
    const trimmedKey = idempotencyKey?.trim();
    if (!trimmedKey) {
      throw new BadRequestException("Idempotency-Key header is required");
    }

    const existing = await this.paymentRepo.findOne({
      where: { idempotencyKey: trimmedKey },
    });
    if (existing) {
      return { payment: existing, deduplicated: true };
    }

    const paymentId = randomUUID();
    const eventId = randomUUID();
    const correlationId = randomUUID();
    const occurredAt = new Date().toISOString();

    const envelope: PaymentEventEnvelope<PaymentInitiatedPayload> = {
      eventId,
      eventType: TOPICS.PAYMENT_INITIATED,
      paymentId,
      accountId: dto.accountId,
      idempotencyKey: trimmedKey,
      correlationId,
      occurredAt,
      payload: {
        amount: dto.amount,
        currency: dto.currency.toUpperCase(),
        simulateFailure: dto.simulateFailure ?? "none",
      },
    };

    try {
      const created = await this.dataSource.transaction(async (manager) => {
        const payment = manager.create(Payment, {
          id: paymentId,
          accountId: dto.accountId,
          idempotencyKey: trimmedKey,
          amount: dto.amount,
          currency: dto.currency.toUpperCase(),
          status: PaymentStatus.INITIATED,
          providerRef: null,
          failureReason: null,
        });
        await manager.save(Payment, payment);

        const outbox = manager.create(OutboxEvent, {
          id: eventId,
          aggregateType: "Payment",
          aggregateId: paymentId,
          partitionKey: dto.accountId,
          topic: TOPICS.PAYMENT_INITIATED,
          eventType: TOPICS.PAYMENT_INITIATED,
          payload: envelope as unknown as Record<string, unknown>,
          headers: {
            [RETRY_HEADERS.CORRELATION_ID]: correlationId,
          },
          status: OutboxStatus.PENDING,
          attempts: 0,
          lastError: null,
          publishedAt: null,
        });
        await manager.save(OutboxEvent, outbox);

        return payment;
      });

      this.metricsService.paymentsCreatedTotal.inc();
      this.metricsService.paymentsTransitionedTotal.inc({
        status: PaymentStatus.INITIATED,
      });

      return { payment: created, deduplicated: false };
    } catch (error) {
      if (
        error instanceof QueryFailedError &&
        (error.driverError as { code?: string } | undefined)?.code === "23505"
      ) {
        const concurrent = await this.paymentRepo.findOne({
          where: { idempotencyKey: trimmedKey },
        });
        if (concurrent) {
          return { payment: concurrent, deduplicated: true };
        }
      }
      throw error;
    }
  }

  async getPayment(id: string): Promise<Payment> {
    const payment = await this.paymentRepo.findOne({ where: { id } });
    if (!payment) {
      throw new NotFoundException(`Payment ${id} not found`);
    }
    return payment;
  }

  async listPayments(accountId?: string): Promise<Payment[]> {
    if (accountId) {
      return this.paymentRepo.find({
        where: { accountId },
        order: { createdAt: "DESC" },
        take: 100,
      });
    }
    return this.paymentRepo.find({
      order: { createdAt: "DESC" },
      take: 100,
    });
  }
}
