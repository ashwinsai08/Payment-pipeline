import {
  Body,
  Controller,
  Get,
  Headers,
  HttpCode,
  HttpStatus,
  Param,
  Post,
  Query,
} from "@nestjs/common";
import type { Payment } from "../database/entities";
import { CreatePaymentDto } from "./dto/create-payment.dto";
import { PaymentsService } from "./payments.service";

@Controller("payments")
export class PaymentsController {
  constructor(private readonly paymentsService: PaymentsService) {}

  @Post()
  @HttpCode(HttpStatus.ACCEPTED)
  async createPayment(
    @Body() dto: CreatePaymentDto,
    @Headers("idempotency-key") idempotencyKey?: string,
  ): Promise<{ payment: Payment; deduplicated: boolean }> {
    return this.paymentsService.createPayment(dto, idempotencyKey);
  }

  @Get()
  async listPayments(
    @Query("accountId") accountId?: string,
  ): Promise<Payment[]> {
    return this.paymentsService.listPayments(accountId);
  }

  @Get(":id")
  async getPayment(@Param("id") id: string): Promise<Payment> {
    return this.paymentsService.getPayment(id);
  }
}
