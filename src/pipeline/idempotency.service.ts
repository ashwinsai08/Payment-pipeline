import { randomUUID } from "node:crypto";
import { Injectable } from "@nestjs/common";
import { DataSource, type EntityManager } from "typeorm";
import { ProcessedEvent } from "../database/entities";

export interface IdempotentResult<T> {
  executed: boolean;
  result?: T;
}

@Injectable()
export class IdempotencyService {
  constructor(private readonly dataSource: DataSource) {}

  /**
   * Executes `work` inside a database transaction only if `(consumerGroup, eventId)`
   * has not already been recorded in `processed_events`.
   */
  async runIdempotently<T>(
    consumerGroup: string,
    eventId: string,
    topic: string,
    work: (manager: EntityManager) => Promise<T>,
  ): Promise<IdempotentResult<T>> {
    return this.dataSource.transaction(async (manager) => {
      const insertResult = await manager
        .createQueryBuilder()
        .insert()
        .into(ProcessedEvent)
        .values({
          id: randomUUID(),
          consumerGroup,
          eventId,
          topic,
        })
        .orIgnore()
        .returning("id")
        .execute();

      const insertedRows = Array.isArray(insertResult.raw)
        ? insertResult.raw
        : [];
      if (insertedRows.length === 0) {
        return { executed: false };
      }

      const result = await work(manager);
      return { executed: true, result };
    });
  }
}
