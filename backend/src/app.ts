import cors from "cors";
import express, { Express, Request, Response } from "express";
import { SlidingWindowRateLimiter } from "./rateLimiter.js";
import { JobStore } from "./store.js";
import { EnqueueRequest, QueueMetrics } from "./types.js";
import { WebhookWorker } from "./worker.js";

export interface PulseQueueContext {
  app: Express;
  store: JobStore;
  rateLimiter: SlidingWindowRateLimiter;
  worker: WebhookWorker;
}

export function createApp(options?: {
  databaseUrl?: string;
  redisUrl?: string;
  maxRequests?: number;
  windowMs?: number;
  maxRetryAttempts?: number;
  baseRetryDelayMs?: number;
  localDataDir?: string;
}): PulseQueueContext {
  const maxRequests = options?.maxRequests ?? Number(process.env.RATE_LIMIT_MAX_REQUESTS ?? 50);
  const windowMs = options?.windowMs ?? Number(process.env.RATE_LIMIT_WINDOW_MS ?? 10000);
  const maxRetryAttempts = options?.maxRetryAttempts ?? Number(process.env.MAX_RETRY_ATTEMPTS ?? 3);
  const baseRetryDelayMs = options?.baseRetryDelayMs ?? Number(process.env.BASE_RETRY_DELAY_MS ?? 800);

  const store = new JobStore(options?.databaseUrl ?? process.env.DATABASE_URL, options?.localDataDir);
  const rateLimiter = new SlidingWindowRateLimiter(
    maxRequests,
    windowMs,
    options?.redisUrl ?? process.env.REDIS_URL
  );
  const worker = new WebhookWorker(store, 10, baseRetryDelayMs);

  // Built-in mock downstream receiver config for live testing of retries & DLQ
  let mockWebhookConfig = {
    failureRate: 0.15,
    simulatedDelayMs: 25,
  };

  const app = express();
  app.use(cors());
  app.use(express.json());

  app.get("/api/health", (_req: Request, res: Response) => {
    res.json({
      status: "ok",
      storage: store.backendName,
      rateLimiter: rateLimiter.backendName,
    });
  });

  app.post("/api/webhooks/enqueue", async (req: Request, res: Response) => {
    const tenant = String(req.header("X-Tenant-Id") ?? "default");
    const rl = await rateLimiter.check(tenant);
    res.setHeader("X-RateLimit-Limit", String(rateLimiter.maxRequests));
    res.setHeader("X-RateLimit-Remaining", String(rl.remaining));

    if (!rl.allowed) {
      res.setHeader("Retry-After", String(Math.ceil(rl.retryAfterMs / 1000)));
      res.status(429).json({
        error: "Rate limit exceeded (sliding window)",
        retryAfterMs: rl.retryAfterMs,
        backend: rl.backend,
      });
      return;
    }

    const body = req.body as Partial<EnqueueRequest>;
    if (!body.targetUrl || !body.eventType) {
      res.status(400).json({ error: "targetUrl and eventType are required" });
      return;
    }

    const idempotencyKey = req.header("Idempotency-Key") ?? body.idempotencyKey;
    const { job, deduplicated } = await store.enqueue(
      {
        targetUrl: body.targetUrl,
        eventType: body.eventType,
        payload: body.payload ?? {},
        idempotencyKey,
        maxAttempts: body.maxAttempts,
      },
      maxRetryAttempts
    );

    res.status(deduplicated ? 200 : 202).json({
      deduplicated,
      job,
    });
  });

  // Burst simulator endpoint for demonstrating sliding-window rate limiting + async queue
  app.post("/api/webhooks/burst", async (req: Request, res: Response) => {
    const count = Math.min(Number(req.body?.count ?? 25), 200);
    const port = req.socket.localPort || 4000;
    const targetUrl = String(req.body?.targetUrl ?? `http://127.0.0.1:${port}/api/mock-webhook`);

    let accepted = 0;
    let rateLimited = 0;

    await Promise.all(
      Array.from({ length: count }, async (_, i) => {
        const rl = await rateLimiter.check("default");
        if (!rl.allowed) {
          rateLimited += 1;
          return;
        }
        accepted += 1;
        await store.enqueue(
          {
            targetUrl,
            eventType: "invoice.payment_succeeded",
            payload: { burstIndex: i + 1, amountUsd: 49.0, timestamp: new Date().toISOString() },
          },
          maxRetryAttempts
        );
      })
    );

    res.json({ requested: count, accepted, rateLimited });
  });

  app.get("/api/jobs", async (req: Request, res: Response) => {
    const status = req.query.status ? String(req.query.status) : undefined;
    const jobs = await store.listJobs(status, 150);
    res.json(jobs);
  });

  app.post("/api/jobs/:id/replay", async (req: Request, res: Response) => {
    const job = await store.replayJob(String(req.params.id));
    if (!job) {
      res.status(404).json({ error: "Job not found" });
      return;
    }
    res.json({ status: "requeued", job });
  });

  app.post("/api/dlq/replay-all", async (_req: Request, res: Response) => {
    const count = await store.replayAllDlq();
    res.json({ requeuedCount: count });
  });

  app.get("/api/metrics", async (_req: Request, res: Response) => {
    const stats = await store.getStats();
    const metrics: QueueMetrics = {
      storageBackend: store.backendName,
      rateLimiterBackend: rateLimiter.backendName,
      queueDepth: stats.queueDepth,
      latencyPercentilesMs: stats.latencyPercentilesMs,
      rateLimiter: {
        maxRequests: rateLimiter.maxRequests,
        windowMs: rateLimiter.windowMs,
        totalChecked: rateLimiter.totalChecked,
        allowedCount: rateLimiter.allowedCount,
        blockedCount: rateLimiter.blockedCount,
      },
      deduplicatedCount: store.deduplicatedCount,
    };
    res.json(metrics);
  });

  // Mock downstream webhook receiver for live testing
  app.get("/api/mock-webhook/config", (_req: Request, res: Response) => {
    res.json(mockWebhookConfig);
  });

  app.post("/api/mock-webhook/config", (req: Request, res: Response) => {
    if (typeof req.body?.failureRate === "number") {
      mockWebhookConfig.failureRate = Math.max(0, Math.min(1, req.body.failureRate));
    }
    if (typeof req.body?.simulatedDelayMs === "number") {
      mockWebhookConfig.simulatedDelayMs = Math.max(0, Math.min(2000, req.body.simulatedDelayMs));
    }
    res.json(mockWebhookConfig);
  });

  app.post("/api/mock-webhook", async (_req: Request, res: Response) => {
    if (mockWebhookConfig.simulatedDelayMs > 0) {
      await new Promise((r) => setTimeout(r, mockWebhookConfig.simulatedDelayMs));
    }
    if (Math.random() < mockWebhookConfig.failureRate) {
      res.status(503).json({ error: "Simulated downstream worker overload" });
      return;
    }
    res.json({ received: true, at: new Date().toISOString() });
  });

  return { app, store, rateLimiter, worker };
}
