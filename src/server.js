const path = require("path");
const express = require("express");
const morgan = require("morgan");
const {
  submitJob,
  getJob,
  listJobs,
  countRunningForTenant,
  CONCURRENCY_LIMIT,
} = require("./jobService");
const {
  RateLimiter,
  MAX_JOBS_PER_WINDOW,
  WINDOW_MS,
} = require("./rateLimiter");
const { getMetrics } = require("./metrics");
const logger = require("./logger");
const { Worker } = require("./worker");

const app = express();
const rateLimiter = new RateLimiter();

const PORT = process.env.PORT || 3000;

app.use(express.json());
app.use(morgan("dev"));
app.use(express.static(path.join(__dirname, "..", "public")));

function requireTenant(req, res, next) {
  const tenantId = req.header("x-tenant-id");
  if (!tenantId) {
    return res.status(401).json({ error: "x-tenant-id header required" });
  }
  req.tenantId = tenantId;
  return next();
}

app.post("/api/jobs", requireTenant, (req, res) => {
  if (!rateLimiter.allow(req.tenantId)) {
    return res.status(429).json({
      error: `Rate limit exceeded (${MAX_JOBS_PER_WINDOW} jobs per ${
        WINDOW_MS / 1000
      }s)`,
    });
  }

  const { payload, idempotencyKey, maxAttempts } = req.body || {};
  if (payload === undefined) {
    return res.status(400).json({ error: "payload is required" });
  }

  const running = countRunningForTenant(req.tenantId);
  if (running >= CONCURRENCY_LIMIT) {
    return res.status(429).json({
      error: `Tenant running job limit reached (${CONCURRENCY_LIMIT})`,
    });
  }

  const job = submitJob({
    tenantId: req.tenantId,
    payload,
    idempotencyKey,
    maxAttempts,
  });

  return res
    .status(202)
    .json({ id: job.id, status: job.status, traceId: job.trace_id });
});

app.get("/api/jobs/:id", requireTenant, (req, res) => {
  const job = getJob(req.params.id);
  if (!job || job.tenant_id !== req.tenantId) {
    return res.status(404).json({ error: "Job not found" });
  }
  return res.json(job);
});

app.get("/api/jobs", requireTenant, (req, res) => {
  const { status } = req.query;
  const jobs = listJobs({ status, tenantId: req.tenantId });
  return res.json(jobs);
});

app.get("/api/dlq", requireTenant, (req, res) => {
  const jobs = listJobs({ status: "dead_letter", tenantId: req.tenantId });
  return res.json(jobs);
});

app.get("/api/metrics", (_req, res) => {
  const metrics = getMetrics();
  return res.json(metrics);
});

app.get("/health", (_req, res) => res.json({ ok: true }));

app.use((err, _req, res, _next) => {
  logger.error("unhandled_error", { error: err?.message || String(err) });
  res.status(500).json({ error: "Internal Server Error" });
});

const worker = new Worker({ intervalMs: 1500 });
worker.start();

app.listen(PORT, () => {
  logger.info("server_started", { port: PORT });
});
