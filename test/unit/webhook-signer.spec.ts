import {
  signWebhookPayload,
  verifyWebhookSignature,
} from "../../src/webhooks/webhook-signer";

describe("webhook-signer", () => {
  const secret = "whsec_test_secret";
  const body = JSON.stringify({ eventId: "evt_1", amount: 5000 });

  it("signs and verifies a valid payload within tolerance", () => {
    const now = 1_700_000_000;
    const headers = signWebhookPayload(secret, now, body);

    expect(headers["X-Webhook-Timestamp"]).toBe("1700000000");
    expect(headers["X-Webhook-Signature"]).toMatch(/^t=1700000000,v1=[0-9a-f]{64}$/);

    const valid = verifyWebhookSignature({
      secret,
      signatureHeader: headers["X-Webhook-Signature"],
      rawBody: body,
      nowSeconds: now + 30,
    });
    expect(valid).toBe(true);
  });

  it("rejects tampered payloads or wrong secrets", () => {
    const now = 1_700_000_000;
    const headers = signWebhookPayload(secret, now, body);

    expect(
      verifyWebhookSignature({
        secret,
        signatureHeader: headers["X-Webhook-Signature"],
        rawBody: JSON.stringify({ eventId: "evt_1", amount: 9999 }),
        nowSeconds: now + 5,
      }),
    ).toBe(false);

    expect(
      verifyWebhookSignature({
        secret: "wrong_secret",
        signatureHeader: headers["X-Webhook-Signature"],
        rawBody: body,
        nowSeconds: now + 5,
      }),
    ).toBe(false);
  });

  it("rejects expired timestamps and malformed signature headers", () => {
    const now = 1_700_000_000;
    const headers = signWebhookPayload(secret, now, body);

    expect(
      verifyWebhookSignature({
        secret,
        signatureHeader: headers["X-Webhook-Signature"],
        rawBody: body,
        toleranceSeconds: 60,
        nowSeconds: now + 120,
      }),
    ).toBe(false);

    expect(
      verifyWebhookSignature({
        secret,
        signatureHeader: "invalid-format",
        rawBody: body,
        nowSeconds: now,
      }),
    ).toBe(false);
  });
});
