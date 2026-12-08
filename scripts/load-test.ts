import { randomUUID } from "node:crypto";

const baseUrl = process.env.API_URL || "http://localhost:3000";
const totalRequests = Number.parseInt(process.env.LOAD_COUNT || "100", 10);
const accountCount = Number.parseInt(process.env.ACCOUNT_COUNT || "6", 10);
const concurrency = Number.parseInt(process.env.CONCURRENCY || "10", 10);

async function sendPayment(index: number): Promise<boolean> {
  const accountId = `acct_${(index % accountCount) + 1}`;
  const response = await fetch(`${baseUrl}/payments`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Idempotency-Key": `load-${randomUUID()}`,
    },
    body: JSON.stringify({
      accountId,
      amount: 1000 + (index % 50) * 100,
      currency: "INR",
    }),
  });
  return response.ok;
}

async function main(): Promise<void> {
  console.log(
    `Sending ${totalRequests} payment requests across ${accountCount} accounts (concurrency=${concurrency}) to ${baseUrl}...`,
  );
  const startedAt = Date.now();
  let nextIndex = 0;
  let succeeded = 0;
  let failed = 0;

  const workers = Array.from({ length: concurrency }, async () => {
    while (nextIndex < totalRequests) {
      const current = nextIndex++;
      const ok = await sendPayment(current);
      if (ok) {
        succeeded += 1;
      } else {
        failed += 1;
      }
    }
  });

  await Promise.all(workers);
  const elapsedMs = Date.now() - startedAt;
  console.log(
    `Done in ${elapsedMs}ms: succeeded=${succeeded}, failed=${failed}`,
  );
}

void main();
