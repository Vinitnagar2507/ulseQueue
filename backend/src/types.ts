export type JobStatus = "pending" | "processing" | "completed" | "retrying" | "dlq";

export interface WebhookJob {
  id: string;
  idempotencyKey: string | null;
  targetUrl: string;
  eventType: string;
  payload: Record<string, unknown>;
  status: JobStatus;
  attempts: number;
  maxAttempts: number;
  nextRunAt: string;
  lastError: string | null;
  lastStatusCode: number | null;
  deliveryLatencyMs: number | null;
  createdAt: string;
  updatedAt: string;
}

export interface EnqueueRequest {
  targetUrl: string;
  eventType: string;
  payload: Record<string, unknown>;
  idempotencyKey?: string;
  maxAttempts?: number;
}

export interface RateLimitResult {
  allowed: boolean;
  remaining: number;
  retryAfterMs: number;
  backend: "redis-lua" | "in-memory-sliding-window";
}

export interface QueueMetrics {
  storageBackend: string;
  rateLimiterBackend: string;
  queueDepth: {
    pending: number;
    processing: number;
    retrying: number;
    completed: number;
    dlq: number;
    total: number;
  };
  latencyPercentilesMs: {
    p50: number;
    p95: number;
    p99: number;
    avg: number;
  };
  rateLimiter: {
    maxRequests: number;
    windowMs: number;
    totalChecked: number;
    allowedCount: number;
    blockedCount: number;
  };
  deduplicatedCount: number;
}
