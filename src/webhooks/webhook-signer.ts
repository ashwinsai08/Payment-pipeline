import { createHmac, timingSafeEqual } from "node:crypto";

export interface SignedWebhookHeaders {
  "X-Webhook-Signature": string;
  "X-Webhook-Timestamp": string;
}

/**
 * Computes an HMAC-SHA256 signature over `${timestamp}.${rawBody}` and formats it as `t=<ts>,v1=<hex>`.
 */
export function signWebhookPayload(
  secret: string,
  timestampSeconds: number,
  rawBody: string,
): SignedWebhookHeaders {
  const signedPayload = `${timestampSeconds}.${rawBody}`;
  const digest = createHmac("sha256", secret)
    .update(signedPayload, "utf8")
    .digest("hex");

  return {
    "X-Webhook-Signature": `t=${timestampSeconds},v1=${digest}`,
    "X-Webhook-Timestamp": String(timestampSeconds),
  };
}

/**
 * Verifies an incoming `X-Webhook-Signature` header (`t=<ts>,v1=<hex>`) with constant-time comparison.
 */
export function verifyWebhookSignature(params: {
  secret: string;
  signatureHeader: string;
  rawBody: string;
  toleranceSeconds?: number;
  nowSeconds?: number;
}): boolean {
  const {
    secret,
    signatureHeader,
    rawBody,
    toleranceSeconds = 300,
    nowSeconds = Math.floor(Date.now() / 1000),
  } = params;

  const parts = new Map<string, string>();
  for (const segment of signatureHeader.split(",")) {
    const [k, v] = segment.split("=", 2);
    if (k && v) {
      parts.set(k.trim(), v.trim());
    }
  }

  const tsStr = parts.get("t");
  const providedHex = parts.get("v1");
  if (!tsStr || !providedHex) {
    return false;
  }

  const timestamp = Number.parseInt(tsStr, 10);
  if (Number.isNaN(timestamp)) {
    return false;
  }

  if (Math.abs(nowSeconds - timestamp) > toleranceSeconds) {
    return false;
  }

  const expectedHex = createHmac("sha256", secret)
    .update(`${timestamp}.${rawBody}`, "utf8")
    .digest("hex");

  const providedBuf = Buffer.from(providedHex, "hex");
  const expectedBuf = Buffer.from(expectedHex, "hex");
  if (providedBuf.length === 0 || providedBuf.length !== expectedBuf.length) {
    return false;
  }

  return timingSafeEqual(providedBuf, expectedBuf);
}
