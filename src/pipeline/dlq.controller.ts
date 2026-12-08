import {
  Body,
  Controller,
  Get,
  Param,
  Post,
  Query,
} from "@nestjs/common";
import type { DlqEvent, DlqStatus } from "../database/entities";
import { DlqService, type ReplayOptions } from "./dlq.service";

@Controller("dlq")
export class DlqController {
  constructor(private readonly dlqService: DlqService) {}

  @Get()
  async list(@Query("status") status?: DlqStatus): Promise<DlqEvent[]> {
    return this.dlqService.listDlqEvents(status);
  }

  @Post("replay")
  async replayAll(
    @Body() options: ReplayOptions = {},
  ): Promise<{ replayedCount: number; ids: string[] }> {
    return this.dlqService.replayAllPending(options);
  }

  @Post(":id/replay")
  async replayOne(
    @Param("id") id: string,
    @Body() options: ReplayOptions = {},
  ): Promise<DlqEvent> {
    return this.dlqService.replayById(id, options);
  }
}
