import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Redis } from "ioredis";
import { RateLimitResult } from "./types.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const LUA_PATH_DIST = path.join(__dirname, "lua", "slidingWindowRateLimit.lua");
const LUA_PATH_SRC = path.resolve(__dirname, "../src/lua/slidingWindowRateLimit.lua");
const LUA_SCRIPT = fs.readFileSync(
  fs.existsSync(LUA_PATH_DIST) ? LUA_PATH_DIST : LUA_PATH_SRC,
  "utf-8"
);

export class SlidingWindowRateLimiter {
  private redis: Redis | null = null;
  private memoryWindows = new Map<string, number[]>();

  public maxRequests: number;
  public windowMs: number;
  public totalChecked = 0;
  public allowedCount = 0;
  public blockedCount = 0;
  public backendName: "redis-lua" | "in-memory-sliding-window" = "in-memory-sliding-window";

  constructor(maxRequests: number, windowMs: number, redisUrl?: string) {
    this.maxRequests = maxRequests;
    this.windowMs = windowMs;
    if (redisUrl) {
      this.redis = new Redis(redisUrl, { lazyConnect: true, maxRetriesPerRequest: 2 });
      this.backendName = "redis-lua";
    }
  }

  async init(): Promise<void> {
    if (this.redis) {
      await this.redis.connect();
    }
  }

  async close(): Promise<void> {
    if (this.redis) {
      await this.redis.quit();
    }
  }

  updateLimits(maxRequests: number, windowMs: number): void {
    this.maxRequests = maxRequests;
    this.windowMs = windowMs;
  }

  async check(tenantKey = "default"): Promise<RateLimitResult> {
    this.totalChecked += 1;
    const now = Date.now();
    const key = `pulsequeue:ratelimit:${tenantKey}`;

    if (this.redis) {
      const member = `${now}-${crypto.randomUUID()}`;
      const raw = (await this.redis.eval(
        LUA_SCRIPT,
        1,
        key,
        String(now),
        String(this.windowMs),
        String(this.maxRequests),
        member
      )) as [number, number, number];

      const allowed = Number(raw[0]) === 1;
      const remaining = Number(raw[1]);
      const retryAfterMs = Number(raw[2]);

      if (allowed) this.allowedCount += 1;
      else this.blockedCount += 1;

      return { allowed, remaining, retryAfterMs, backend: "redis-lua" };
    }

    // Exact sliding-window fallback in memory
    const clearBefore = now - this.windowMs;
    const timestamps = (this.memoryWindows.get(key) ?? []).filter((t) => t > clearBefore);

    if (timestamps.length < this.maxRequests) {
      timestamps.push(now);
      this.memoryWindows.set(key, timestamps);
      this.allowedCount += 1;
      return {
        allowed: true,
        remaining: this.maxRequests - timestamps.length,
        retryAfterMs: 0,
        backend: "in-memory-sliding-window",
      };
    }

    this.memoryWindows.set(key, timestamps);
    this.blockedCount += 1;
    const oldest = timestamps[0] ?? now;
    return {
      allowed: false,
      remaining: 0,
      retryAfterMs: Math.max(0, this.windowMs - (now - oldest)),
      backend: "in-memory-sliding-window",
    };
  }
}
