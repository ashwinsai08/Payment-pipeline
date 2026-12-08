import { Logger } from "@nestjs/common";
import type { Consumer, EachMessagePayload } from "kafkajs";
import type { KafkaService } from "../kafka/kafka.service";

/**
 * Attaches a KafkaJS consumer to one or more topics with `autoCommit: false`
 * and commits each message offset only after `handler` finishes.
 */
export async function startManualCommitConsumer(params: {
  kafkaService: KafkaService;
  groupId: string;
  topics: string[];
  logger: Logger;
  handler: (payload: EachMessagePayload) => Promise<void>;
}): Promise<Consumer> {
  const consumer = await params.kafkaService.createConsumer(params.groupId);
  await consumer.subscribe({
    topics: params.topics,
    fromBeginning: true,
  });

  await consumer.run({
    autoCommit: false,
    eachMessage: async (payload) => {
      try {
        await params.handler(payload);
      } finally {
        const nextOffset = (BigInt(payload.message.offset) + 1n).toString();
        await consumer.commitOffsets([
          {
            topic: payload.topic,
            partition: payload.partition,
            offset: nextOffset,
          },
        ]);
      }
    },
  });

  params.logger.log(
    `Consumer [${params.groupId}] subscribed to [${params.topics.join(", ")}]`,
  );
  return consumer;
}
