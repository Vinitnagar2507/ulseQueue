import "dotenv/config";
import { createApp } from "./app.js";

const PORT = Number(process.env.PORT ?? 4000);

async function main() {
  const { app, store, rateLimiter, worker } = createApp();
  await store.init();
  await rateLimiter.init();
  worker.start(200);

  const server = app.listen(PORT, "127.0.0.1", () => {
    console.log(`PulseQueue backend listening on http://127.0.0.1:${PORT}`);
    console.log(`Storage: ${store.backendName} | Rate Limiter: ${rateLimiter.backendName}`);
  });

  const shutdown = async () => {
    worker.stop();
    await rateLimiter.close();
    await store.close();
    server.close(() => process.exit(0));
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((err) => {
  console.error("Failed to start PulseQueue:", err);
  process.exit(1);
});
