import { JobStore } from "./store.js";
import { WebhookJob } from "./types.js";

export class WebhookWorker {
  private timer: NodeJS.Timeout | null = null;
  private isTicking = false;

  constructor(
    private store: JobStore,
    private concurrency = 10,
    private baseRetryDelayMs = 1000
  ) {}

  start(pollIntervalMs = 200): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      void this.tick();
    }, pollIntervalMs);
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  async tick(): Promise<void> {
    if (this.isTicking) return;
    this.isTicking = true;
    try {
      const jobs = await this.store.claimDueJobs(this.concurrency);
      if (jobs.length > 0) {
        await Promise.all(jobs.map((job) => this.deliver(job)));
      }
    } finally {
      this.isTicking = false;
    }
  }

  private async deliver(job: WebhookJob): Promise<void> {
    const start = performance.now();
    try {
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 5000);

      const res = await fetch(job.targetUrl, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "X-PulseQueue-Job-Id": job.id,
          "X-PulseQueue-Event": job.eventType,
          ...(job.idempotencyKey ? { "Idempotency-Key": job.idempotencyKey } : {}),
        },
        body: JSON.stringify(job.payload),
        signal: controller.signal,
      });

      clearTimeout(timeout);
      const latencyMs = Number((performance.now() - start).toFixed(2));

      if (res.ok) {
        await this.store.markCompleted(job.id, res.status, latencyMs);
      } else {
        const text = await res.text().catch(() => "");
        await this.store.markFailedOrDlq(
          job.id,
          `HTTP ${res.status}${text ? `: ${text.slice(0, 120)}` : ""}`,
          res.status,
          this.baseRetryDelayMs
        );
      }
    } catch (err) {
      const message = err instanceof Error ? err.message : "Network delivery error";
      await this.store.markFailedOrDlq(job.id, message, null, this.baseRetryDelayMs);
    }
  }
}
