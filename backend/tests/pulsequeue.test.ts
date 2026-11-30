import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import request from "supertest";
import { afterEach, describe, expect, it } from "vitest";
import { createApp } from "../src/app.js";

describe("PulseQueue End-to-End", () => {
  const tempDirs: string[] = [];

  afterEach(() => {
    for (const d of tempDirs) {
      fs.rmSync(d, { recursive: true, force: true });
    }
    tempDirs.length = 0;
  });

  it("enforces idempotency keys and sliding-window rate limits", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pq-test-"));
    tempDirs.push(tmpDir);

    const { app, store, rateLimiter } = createApp({
      maxRequests: 3,
      windowMs: 10_000,
      localDataDir: tmpDir,
    });
    await store.init();
    await rateLimiter.init();

    // 1st enqueue with Idempotency-Key
    const r1 = await request(app)
      .post("/api/webhooks/enqueue")
      .set("Idempotency-Key", "idem-123")
      .send({
        targetUrl: "http://127.0.0.1:4000/api/mock-webhook",
        eventType: "payment.succeeded",
        payload: { amount: 50 },
      });
    expect(r1.status).toBe(202);
    expect(r1.body.deduplicated).toBe(false);

    // 2nd enqueue with same Idempotency-Key -> deduplicated
    const r2 = await request(app)
      .post("/api/webhooks/enqueue")
      .set("Idempotency-Key", "idem-123")
      .send({
        targetUrl: "http://127.0.0.1:4000/api/mock-webhook",
        eventType: "payment.succeeded",
        payload: { amount: 50 },
      });
    expect(r2.status).toBe(200);
    expect(r2.body.deduplicated).toBe(true);
    expect(r2.body.job.id).toBe(r1.body.job.id);

    // 3rd request allowed, 4th request hits 429 sliding-window rate limit
    const r3 = await request(app)
      .post("/api/webhooks/enqueue")
      .send({ targetUrl: "http://127.0.0.1:4000/api/mock-webhook", eventType: "a", payload: {} });
    expect(r3.status).toBe(202);

    const r4 = await request(app)
      .post("/api/webhooks/enqueue")
      .send({ targetUrl: "http://127.0.0.1:4000/api/mock-webhook", eventType: "b", payload: {} });
    expect(r4.status).toBe(429);
    expect(r4.body.error).toContain("Rate limit exceeded");
  });

  it("routes failed deliveries to DLQ after maxAttempts and supports one-click replay", async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pq-dlq-"));
    tempDirs.push(tmpDir);

    const { app, store, rateLimiter } = createApp({
      maxRequests: 20,
      windowMs: 10_000,
      maxRetryAttempts: 2,
      baseRetryDelayMs: 10,
      localDataDir: tmpDir,
    });
    await store.init();
    await rateLimiter.init();

    const enq = await request(app)
      .post("/api/webhooks/enqueue")
      .send({
        targetUrl: "http://127.0.0.1:1/unreachable",
        eventType: "webhook.fail",
        payload: { test: true },
        maxAttempts: 2,
      });
    const jobId = enq.body.job.id as string;

    // Simulate 2 failures -> transitions to DLQ
    await store.markFailedOrDlq(jobId, "ECONNREFUSED", null, 10);
    await store.markFailedOrDlq(jobId, "ECONNREFUSED", null, 10);

    const dlqJobs = await store.listJobs("dlq");
    expect(dlqJobs.length).toBe(1);
    expect(dlqJobs[0].id).toBe(jobId);

    // One-click replay
    const replay = await request(app).post(`/api/jobs/${jobId}/replay`);
    expect(replay.status).toBe(200);
    expect(replay.body.job.status).toBe("pending");
    expect(replay.body.job.attempts).toBe(0);
  });
});
