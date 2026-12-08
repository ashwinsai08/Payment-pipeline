import { Injectable, NotFoundException } from "@nestjs/common";
import { InjectRepository } from "@nestjs/typeorm";
import { Repository } from "typeorm";
import { DlqEvent, DlqStatus } from "../database/entities";
import { RETRY_HEADERS } from "../events/contracts";
import { KafkaService } from "../kafka/kafka.service";

export interface ReplayOptions {
  clearSimulatedFailure?: boolean;
}

@Injectable()
export class DlqService {
  constructor(
    @InjectRepository(DlqEvent)
    private readonly dlqRepo: Repository<DlqEvent>,
    private readonly kafkaService: KafkaService,
  ) {}

  async listDlqEvents(status?: DlqStatus): Promise<DlqEvent[]> {
    if (status) {
      return this.dlqRepo.find({
        where: { status },
        order: { createdAt: "DESC" },
        take: 100,
      });
    }
    return this.dlqRepo.find({
      order: { createdAt: "DESC" },
      take: 100,
    });
  }

  async replayById(id: string, options: ReplayOptions = {}): Promise<DlqEvent> {
    const record = await this.dlqRepo.findOne({ where: { id } });
    if (!record) {
      throw new NotFoundException(`DLQ event ${id} not found`);
    }

    const payloadToSend = structuredClone(record.payload);
    if (
      options.clearSimulatedFailure &&
      typeof payloadToSend.payload === "object" &&
      payloadToSend.payload !== null
    ) {
      (payloadToSend.payload as Record<string, unknown>).simulateFailure =
        "none";
    }

    await this.kafkaService.publish({
      topic: record.originalTopic,
      key: record.partitionKey,
      value: JSON.stringify(payloadToSend),
      headers: {
        ...(record.headers ?? {}),
        [RETRY_HEADERS.RETRY_COUNT]: "0",
        [RETRY_HEADERS.REPLAYED_FROM_DLQ]: "true",
      },
    });

    record.status = DlqStatus.REPLAYED;
    record.replayedAt = new Date();
    return this.dlqRepo.save(record);
  }

  async replayAllPending(
    options: ReplayOptions = {},
  ): Promise<{ replayedCount: number; ids: string[] }> {
    const pending = await this.dlqRepo.find({
      where: { status: DlqStatus.PENDING },
      order: { createdAt: "ASC" },
    });

    const ids: string[] = [];
    for (const item of pending) {
      await this.replayById(item.id, options);
      ids.push(item.id);
    }

    return {
      replayedCount: ids.length,
      ids,
    };
  }
}
