import { useEffect, useState } from "react";
import {
  Activity,
  AlertTriangle,
  Gauge,
  Play,
  RefreshCw,
  Send,
  ShieldAlert,
  Zap,
} from "lucide-react";

type JobStatus = "pending" | "processing" | "retrying" | "completed" | "dlq";

interface WebhookJob {
  id: string;
  idempotencyKey: string | null;
  targetUrl: string;
  eventType: string;
  payload: Record<string, unknown>;
  status: JobStatus;
  attempts: number;
  maxAttempts: number;
  lastError: string | null;
  lastStatusCode: number | null;
  deliveryLatencyMs: number | null;
  createdAt: string;
}

interface QueueMetrics {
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

export default function App() {
  const [metrics, setMetrics] = useState<QueueMetrics | null>(null);
  const [jobs, setJobs] = useState<WebhookJob[]>([]);
  const [statusFilter, setStatusFilter] = useState<string>("all");
  const [eventType, setEventType] = useState("order.created");
  const [idempotencyKey, setIdempotencyKey] = useState("");
  const [failureRate, setFailureRate] = useState(0.15);
  const [burstResult, setBurstResult] = useState<string>("");

  const refresh = async () => {
    try {
      const qs = statusFilter !== "all" ? `?status=${statusFilter}` : "";
      const [mRes, jRes] = await Promise.all([
        fetch("/api/metrics"),
        fetch(`/api/jobs${qs}`),
      ]);
      if (mRes.ok) setMetrics(await mRes.json());
      if (jRes.ok) setJobs(await jRes.json());
    } catch (e) {
      console.error(e);
    }
  };

  useEffect(() => {
    refresh();
    const id = setInterval(refresh, 1000);
    return () => clearInterval(id);
  }, [statusFilter]);

  const handleEnqueue = async (e: React.FormEvent) => {
    e.preventDefault();
    const res = await fetch("/api/webhooks/enqueue", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        ...(idempotencyKey.trim() ? { "Idempotency-Key": idempotencyKey.trim() } : {}),
      },
      body: JSON.stringify({
        targetUrl: "http://127.0.0.1:4000/api/mock-webhook",
        eventType,
        payload: { orderId: `ord_${Date.now()}`, total: 129.99 },
      }),
    });
    const data = await res.json();
    if (res.status === 429) {
      setBurstResult(`Rate limited (429): retry in ${data.retryAfterMs}ms`);
    } else if (data.deduplicated) {
      setBurstResult(`Idempotency hit: returned existing job ${data.job.id.slice(0, 8)}`);
    } else {
      setBurstResult(`Enqueued job ${data.job.id.slice(0, 8)}`);
    }
    await refresh();
  };

  const handleBurst = async (count: number) => {
    const res = await fetch("/api/webhooks/burst", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ count }),
    });
    const data = await res.json();
    setBurstResult(
      `Burst (${data.requested}): ${data.accepted} accepted, ${data.rateLimited} rate-limited (429)`
    );
    await refresh();
  };

  const handleReplay = async (jobId: string) => {
    await fetch(`/api/jobs/${jobId}/replay`, { method: "POST" });
    await refresh();
  };

  const handleReplayAllDlq = async () => {
    const res = await fetch("/api/dlq/replay-all", { method: "POST" });
    const data = await res.json();
    setBurstResult(`Requeued ${data.requeuedCount} DLQ job(s)`);
    await refresh();
  };

  const updateFailureRate = async (val: number) => {
    setFailureRate(val);
    await fetch("/api/mock-webhook/config", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ failureRate: val }),
    });
  };

  return (
    <div className="page">
      <header className="header">
        <div className="brand">
          <div className="brand-badge">
            <Zap size={20} />
          </div>
          <div>
            <h1>PulseQueue</h1>
            <p>Distributed Rate-Limited Webhook &amp; Job Processing Engine</p>
          </div>
        </div>

        {metrics && (
          <div className="env-pills">
            <div className="pill">
              Storage: <strong>{metrics.storageBackend}</strong>
            </div>
            <div className="pill">
              Rate Limiter: <strong>{metrics.rateLimiterBackend}</strong>
            </div>
            <div className="pill">
              Deduplicated: <strong>{metrics.deduplicatedCount}</strong>
            </div>
          </div>
        )}
      </header>

      {metrics && (
        <section className="kpi-grid">
          <div className="kpi-card">
            <div className="kpi-title">
              <span>Queue Depth (Active / Completed)</span>
              <Activity size={15} color="#818cf8" />
            </div>
            <div className="kpi-value">
              {metrics.queueDepth.pending + metrics.queueDepth.processing + metrics.queueDepth.retrying}{" "}
              <span style={{ fontSize: 14, color: "var(--muted)" }}>
                / {metrics.queueDepth.completed} done
              </span>
            </div>
            <div className="kpi-sub">
              Pending: {metrics.queueDepth.pending} • Retrying: {metrics.queueDepth.retrying}
            </div>
          </div>

          <div className="kpi-card">
            <div className="kpi-title">
              <span>Delivery Latency Percentiles</span>
              <Gauge size={15} color="#10b981" />
            </div>
            <div className="kpi-value">
              {metrics.latencyPercentilesMs.p95}ms{" "}
              <span style={{ fontSize: 14, color: "var(--muted)" }}>p95</span>
            </div>
            <div className="kpi-sub">
              p50: {metrics.latencyPercentilesMs.p50}ms • p99: {metrics.latencyPercentilesMs.p99}ms
            </div>
          </div>

          <div className="kpi-card">
            <div className="kpi-title">
              <span>Sliding-Window Rate Limiter</span>
              <ShieldAlert size={15} color="#f59e0b" />
            </div>
            <div className="kpi-value">
              {metrics.rateLimiter.allowedCount}{" "}
              <span style={{ fontSize: 14, color: "#f87171" }}>
                / {metrics.rateLimiter.blockedCount} blocked
              </span>
            </div>
            <div className="kpi-sub">
              Limit: {metrics.rateLimiter.maxRequests} req / {metrics.rateLimiter.windowMs / 1000}s
            </div>
          </div>

          <div className="kpi-card">
            <div className="kpi-title">
              <span>Dead-Letter Queue (DLQ)</span>
              <AlertTriangle size={15} color="#ef4444" />
            </div>
            <div className="kpi-value" style={{ color: metrics.queueDepth.dlq > 0 ? "#f87171" : "inherit" }}>
              {metrics.queueDepth.dlq}
            </div>
            <div className="kpi-sub">
              <button
                className="btn secondary"
                style={{ padding: "4px 8px", fontSize: 11, marginTop: 2 }}
                onClick={handleReplayAllDlq}
                disabled={metrics.queueDepth.dlq === 0}
              >
                <RefreshCw size={12} /> Replay All DLQ
              </button>
            </div>
          </div>
        </section>
      )}

      <section className="controls-grid">
        <div className="card">
          <h2>
            <Send size={15} color="#818cf8" /> Enqueue Webhook Event (with Idempotency)
          </h2>
          <form className="form-row" onSubmit={handleEnqueue}>
            <input
              type="text"
              value={eventType}
              onChange={(e) => setEventType(e.target.value)}
              placeholder="Event type (e.g. order.created)"
            />
            <input
              type="text"
              value={idempotencyKey}
              onChange={(e) => setIdempotencyKey(e.target.value)}
              placeholder="Optional Idempotency-Key"
            />
            <button className="btn" type="submit">
              Enqueue
            </button>
          </form>
          {burstResult && (
            <p style={{ fontSize: 12, color: "#a5b4fc", margin: "10px 0 0" }}>{burstResult}</p>
          )}
        </div>

        <div className="card">
          <h2>
            <Play size={15} color="#10b981" /> Burst Load &amp; Chaos Simulator
          </h2>
          <div className="form-row" style={{ alignItems: "center" }}>
            <button className="btn secondary" onClick={() => handleBurst(20)}>
              Send 20 Events
            </button>
            <button className="btn danger" onClick={() => handleBurst(65)}>
              Burst 65 Events (Trigger 429)
            </button>
            <label style={{ fontSize: 12, color: "var(--muted)", marginLeft: "auto" }}>
              Downstream Fail Rate: <strong>{Math.round(failureRate * 100)}%</strong>
              <input
                type="range"
                min={0}
                max={1}
                step={0.05}
                value={failureRate}
                onChange={(e) => updateFailureRate(Number(e.target.value))}
                style={{ display: "block", width: 140 }}
              />
            </label>
          </div>
        </div>
      </section>

      <section className="card">
        <div
          style={{
            display: "flex",
            alignItems: "center",
            justifyContent: "space-between",
            marginBottom: 12,
            flexWrap: "wrap",
            gap: 10,
          }}
        >
          <h2 style={{ margin: 0 }}>Webhook Delivery &amp; DLQ Stream ({jobs.length})</h2>
          <div className="filter-tabs">
            {["all", "pending", "retrying", "completed", "dlq"].map((s) => (
              <button
                key={s}
                className={`tab ${statusFilter === s ? "active" : ""}`}
                onClick={() => setStatusFilter(s)}
              >
                {s.toUpperCase()}
              </button>
            ))}
          </div>
        </div>

        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Job ID</th>
                <th>Event</th>
                <th>Idempotency Key</th>
                <th>Status</th>
                <th>Attempts</th>
                <th>Latency</th>
                <th>Last Error</th>
                <th>Action</th>
              </tr>
            </thead>
            <tbody>
              {jobs.map((job) => (
                <tr key={job.id}>
                  <td style={{ fontFamily: "monospace" }}>{job.id.slice(0, 8)}</td>
                  <td>{job.eventType}</td>
                  <td style={{ color: "var(--muted)" }}>{job.idempotencyKey || "—"}</td>
                  <td>
                    <span className={`status-badge status-${job.status}`}>{job.status}</span>
                  </td>
                  <td>
                    {job.attempts} / {job.maxAttempts}
                  </td>
                  <td>{job.deliveryLatencyMs !== null ? `${job.deliveryLatencyMs}ms` : "—"}</td>
                  <td style={{ color: "#fca5a5", maxWidth: 220, overflow: "hidden", textOverflow: "ellipsis" }}>
                    {job.lastError || "—"}
                  </td>
                  <td>
                    <button
                      className="btn secondary"
                      style={{ padding: "4px 10px", fontSize: 11 }}
                      onClick={() => handleReplay(job.id)}
                      title="One-click payload replay"
                    >
                      <RefreshCw size={12} /> Replay
                    </button>
                  </td>
                </tr>
              ))}
              {jobs.length === 0 && (
                <tr>
                  <td colSpan={8} style={{ textAlign: "center", color: "var(--muted)", padding: 24 }}>
                    No jobs yet. Enqueue an event or trigger a burst load above.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </section>
    </div>
  );
}
