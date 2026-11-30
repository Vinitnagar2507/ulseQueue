import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import pg from "pg";
import { EnqueueRequest, JobStatus, WebhookJob } from "./types.js";

const { Pool } = pg;

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.ceil((p / 100) * sorted.length) - 1;
  return Number(sorted[Math.max(0, Math.min(idx, sorted.length - 1))].toFixed(2));
}

export class JobStore {
  private pool: pg.Pool | null = null;
  private localFilePath: string;
  private localJobs = new Map<string, WebhookJob>();
  private idempotencyIndex = new Map<string, string>();
  public backendName = "local-persistent-store";
  public deduplicatedCount = 0;

  constructor(databaseUrl?: string, localDataDir = path.resolve("data")) {
    this.localFilePath = path.join(localDataDir, "pulsequeue.json");
    if (databaseUrl) {
      this.pool = new Pool({ connectionString: databaseUrl });
      this.backendName = "postgresql";
    }
  }

  async init(): Promise<void> {
    if (this.pool) {
      await this.pool.query(`
        CREATE TABLE IF NOT EXISTS webhook_jobs (
          id UUID PRIMARY KEY,
          idempotency_key TEXT UNIQUE,
          target_url TEXT NOT NULL,
          event_type TEXT NOT NULL,
          payload JSONB NOT NULL,
          status TEXT NOT NULL DEFAULT 'pending',
          attempts INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL DEFAULT 3,
          next_run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          last_error TEXT,
          last_status_code INTEGER,
          delivery_latency_ms DOUBLE PRECISION,
          created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
          updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
      `);
      return;
    }

    fs.mkdirSync(path.dirname(this.localFilePath), { recursive: true });
    if (fs.existsSync(this.localFilePath)) {
      const raw = JSON.parse(fs.readFileSync(this.localFilePath, "utf-8")) as WebhookJob[];
      for (const job of raw) {
        if (job.status === "processing") {
          job.status = "pending";
        }
        this.localJobs.set(job.id, job);
        if (job.idempotencyKey) {
          this.idempotencyIndex.set(job.idempotencyKey, job.id);
        }
      }
    }
  }

  async close(): Promise<void> {
    if (this.pool) {
      await this.pool.end();
    }
  }

  private persistLocal(): void {
    const all = Array.from(this.localJobs.values()).slice(-1000);
    fs.writeFileSync(this.localFilePath, JSON.stringify(all, null, 2));
  }

  async enqueue(req: EnqueueRequest, defaultMaxAttempts: number): Promise<{ job: WebhookJob; deduplicated: boolean }> {
    const idempotencyKey = req.idempotencyKey?.trim() || null;

    if (this.pool) {
      if (idempotencyKey) {
        const existing = await this.pool.query(
          "SELECT * FROM webhook_jobs WHERE idempotency_key = $1",
          [idempotencyKey]
        );
        if (existing.rows.length > 0) {
          this.deduplicatedCount += 1;
          return { job: this.mapPgRow(existing.rows[0]), deduplicated: true };
        }
      }

      const id = crypto.randomUUID();
      const maxAttempts = req.maxAttempts ?? defaultMaxAttempts;
      const res = await this.pool.query(
        `INSERT INTO webhook_jobs (id, idempotency_key, target_url, event_type, payload, status, max_attempts)
         VALUES ($1, $2, $3, $4, $5::jsonb, 'pending', $6)
         RETURNING *`,
        [id, idempotencyKey, req.targetUrl, req.eventType, JSON.stringify(req.payload), maxAttempts]
      );
      return { job: this.mapPgRow(res.rows[0]), deduplicated: false };
    }

    if (idempotencyKey && this.idempotencyIndex.has(idempotencyKey)) {
      const existingId = this.idempotencyIndex.get(idempotencyKey)!;
      const existingJob = this.localJobs.get(existingId);
      if (existingJob) {
        this.deduplicatedCount += 1;
        return { job: existingJob, deduplicated: true };
      }
    }

    const now = new Date().toISOString();
    const job: WebhookJob = {
      id: crypto.randomUUID(),
      idempotencyKey,
      targetUrl: req.targetUrl,
      eventType: req.eventType,
      payload: req.payload,
      status: "pending",
      attempts: 0,
      maxAttempts: req.maxAttempts ?? defaultMaxAttempts,
      nextRunAt: now,
      lastError: null,
      lastStatusCode: null,
      deliveryLatencyMs: null,
      createdAt: now,
      updatedAt: now,
    };
    this.localJobs.set(job.id, job);
    if (idempotencyKey) {
      this.idempotencyIndex.set(idempotencyKey, job.id);
    }
    this.persistLocal();
    return { job, deduplicated: false };
  }

  async claimDueJobs(limit: number): Promise<WebhookJob[]> {
    const nowIso = new Date().toISOString();
    if (this.pool) {
      const res = await this.pool.query(
        `WITH cte AS (
           SELECT id FROM webhook_jobs
           WHERE status IN ('pending', 'retrying') AND next_run_at <= NOW()
           ORDER BY next_run_at ASC
           LIMIT $1
           FOR UPDATE SKIP LOCKED
         )
         UPDATE webhook_jobs j
         SET status = 'processing', updated_at = NOW()
         FROM cte
         WHERE j.id = cte.id
         RETURNING j.*`,
        [limit]
      );
      return res.rows.map((r) => this.mapPgRow(r));
    }

    const due: WebhookJob[] = [];
    for (const job of this.localJobs.values()) {
      if ((job.status === "pending" || job.status === "retrying") && job.nextRunAt <= nowIso) {
        job.status = "processing";
        job.updatedAt = nowIso;
        due.push({ ...job });
        if (due.length >= limit) break;
      }
    }
    if (due.length > 0) this.persistLocal();
    return due;
  }

  async markCompleted(id: string, statusCode: number, latencyMs: number): Promise<void> {
    if (this.pool) {
      await this.pool.query(
        `UPDATE webhook_jobs
         SET status = 'completed', attempts = attempts + 1, last_status_code = $2,
             delivery_latency_ms = $3, last_error = NULL, updated_at = NOW()
         WHERE id = $1`,
        [id, statusCode, latencyMs]
      );
      return;
    }

    const job = this.localJobs.get(id);
    if (!job) return;
    job.status = "completed";
    job.attempts += 1;
    job.lastStatusCode = statusCode;
    job.deliveryLatencyMs = latencyMs;
    job.lastError = null;
    job.updatedAt = new Date().toISOString();
    this.persistLocal();
  }

  async markFailedOrDlq(
    id: string,
    errorMsg: string,
    statusCode: number | null,
    baseDelayMs: number
  ): Promise<void> {
    if (this.pool) {
      const res = await this.pool.query("SELECT attempts, max_attempts FROM webhook_jobs WHERE id = $1", [id]);
      if (res.rows.length === 0) return;
      const nextAttempts = Number(res.rows[0].attempts) + 1;
      const maxAttempts = Number(res.rows[0].max_attempts);
      const isDlq = nextAttempts >= maxAttempts;
      const backoffMs = baseDelayMs * Math.pow(2, Math.max(0, nextAttempts - 1));
      const nextStatus: JobStatus = isDlq ? "dlq" : "retrying";

      await this.pool.query(
        `UPDATE webhook_jobs
         SET status = $2, attempts = $3, last_error = $4, last_status_code = $5,
             next_run_at = NOW() + ($6 || ' milliseconds')::interval, updated_at = NOW()
         WHERE id = $1`,
        [id, nextStatus, nextAttempts, errorMsg, statusCode, String(backoffMs)]
      );
      return;
    }

    const job = this.localJobs.get(id);
    if (!job) return;
    job.attempts += 1;
    job.lastError = errorMsg;
    job.lastStatusCode = statusCode;
    job.updatedAt = new Date().toISOString();
    if (job.attempts >= job.maxAttempts) {
      job.status = "dlq";
    } else {
      job.status = "retrying";
      const jitter = Math.floor(Math.random() * 150);
      const backoffMs = baseDelayMs * Math.pow(2, Math.max(0, job.attempts - 1)) + jitter;
      job.nextRunAt = new Date(Date.now() + backoffMs).toISOString();
    }
    this.persistLocal();
  }

  async replayJob(id: string): Promise<WebhookJob | null> {
    if (this.pool) {
      const res = await this.pool.query(
        `UPDATE webhook_jobs
         SET status = 'pending', attempts = 0, next_run_at = NOW(), last_error = NULL, updated_at = NOW()
         WHERE id = $1
         RETURNING *`,
        [id]
      );
      return res.rows.length > 0 ? this.mapPgRow(res.rows[0]) : null;
    }

    const job = this.localJobs.get(id);
    if (!job) return null;
    const now = new Date().toISOString();
    job.status = "pending";
    job.attempts = 0;
    job.nextRunAt = now;
    job.lastError = null;
    job.updatedAt = now;
    this.persistLocal();
    return job;
  }

  async replayAllDlq(): Promise<number> {
    if (this.pool) {
      const res = await this.pool.query(
        `UPDATE webhook_jobs
         SET status = 'pending', attempts = 0, next_run_at = NOW(), last_error = NULL, updated_at = NOW()
         WHERE status = 'dlq'`
      );
      return res.rowCount ?? 0;
    }

    let count = 0;
    const now = new Date().toISOString();
    for (const job of this.localJobs.values()) {
      if (job.status === "dlq") {
        job.status = "pending";
        job.attempts = 0;
        job.nextRunAt = now;
        job.lastError = null;
        job.updatedAt = now;
        count += 1;
      }
    }
    if (count > 0) this.persistLocal();
    return count;
  }

  async listJobs(statusFilter?: string, limit = 100): Promise<WebhookJob[]> {
    if (this.pool) {
      const res = statusFilter
        ? await this.pool.query(
            "SELECT * FROM webhook_jobs WHERE status = $1 ORDER BY created_at DESC LIMIT $2",
            [statusFilter, limit]
          )
        : await this.pool.query(
            "SELECT * FROM webhook_jobs ORDER BY created_at DESC LIMIT $1",
            [limit]
          );
      return res.rows.map((r) => this.mapPgRow(r));
    }

    let items = Array.from(this.localJobs.values());
    if (statusFilter) {
      items = items.filter((j) => j.status === statusFilter);
    }
    items.sort((a, b) => b.createdAt.localeCompare(a.createdAt));
    return items.slice(0, limit);
  }

  async getStats(): Promise<{
    queueDepth: { pending: number; processing: number; retrying: number; completed: number; dlq: number; total: number };
    latencyPercentilesMs: { p50: number; p95: number; p99: number; avg: number };
  }> {
    const jobs = await this.listJobs(undefined, 1000);
    const depth = { pending: 0, processing: 0, retrying: 0, completed: 0, dlq: 0, total: jobs.length };
    const latencies: number[] = [];

    for (const j of jobs) {
      depth[j.status] += 1;
      if (j.deliveryLatencyMs !== null) {
        latencies.push(j.deliveryLatencyMs);
      }
    }
    latencies.sort((a, b) => a - b);
    const avg =
      latencies.length > 0
        ? Number((latencies.reduce((a, b) => a + b, 0) / latencies.length).toFixed(2))
        : 0;

    return {
      queueDepth: depth,
      latencyPercentilesMs: {
        p50: percentile(latencies, 50),
        p95: percentile(latencies, 95),
        p99: percentile(latencies, 99),
        avg,
      },
    };
  }

  private mapPgRow(r: Record<string, unknown>): WebhookJob {
    return {
      id: String(r.id),
      idempotencyKey: r.idempotency_key ? String(r.idempotency_key) : null,
      targetUrl: String(r.target_url),
      eventType: String(r.event_type),
      payload: (r.payload as Record<string, unknown>) ?? {},
      status: r.status as JobStatus,
      attempts: Number(r.attempts),
      maxAttempts: Number(r.max_attempts),
      nextRunAt: new Date(String(r.next_run_at)).toISOString(),
      lastError: r.last_error ? String(r.last_error) : null,
      lastStatusCode: r.last_status_code !== null ? Number(r.last_status_code) : null,
      deliveryLatencyMs: r.delivery_latency_ms !== null ? Number(r.delivery_latency_ms) : null,
      createdAt: new Date(String(r.created_at)).toISOString(),
      updatedAt: new Date(String(r.updated_at)).toISOString(),
    };
  }
}
