const logger = require("./logger");
const {
  leaseNextJob,
  markCompleted,
  markFailed,
  parsePayload,
  DEFAULT_LEASE_MS,
} = require("./jobService");

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function remainingLeaseMs(job) {
  if (!job.lease_expires_at) return DEFAULT_LEASE_MS;
  return job.lease_expires_at - Date.now();
}

async function sleepWithLease(job, ms) {
  const remaining = remainingLeaseMs(job);
  if (remaining <= 0) {
    throw new Error("lease_expired");
  }
  await Promise.race([
    sleep(ms),
    new Promise((_, reject) =>
      setTimeout(() => reject(new Error("lease_expired")), remaining)
    ),
  ]);
}

async function processJob(job) {
  const payload = parsePayload(job.payload);

  if (payload?.fail) {
    throw new Error("job requested failure");
  }

  if (payload?.action === "sleep") {
    const duration = Number(payload.durationMs || 2000);
    await sleepWithLease(job, duration);
    return { ok: true, waitedMs: duration };
  }

  if (payload?.action === "uppercase" && payload.text) {
    await sleepWithLease(job, 500);
    return { text: String(payload.text).toUpperCase() };
  }

  await sleepWithLease(job, 1000);
  return { echo: payload };
}

class Worker {
  constructor({ id, intervalMs = 2000 } = {}) {
    this.id = id || `worker-${Math.random().toString(16).slice(2, 8)}`;
    this.intervalMs = intervalMs;
    this.timer = null;
  }

  start() {
    if (this.timer) return;
    logger.info("worker_started", { workerId: this.id });
    this.timer = setInterval(() => {
      try {
        const job = leaseNextJob(this.id);
        if (!job) {
          return;
        }
        Promise.resolve(processJob(job))
          .then((result) => markCompleted(job, result, this.id))
          .catch((err) => markFailed(job, err));
      } catch (err) {
        logger.error("worker_tick_error", {
          error: err?.message || String(err),
        });
      }
    }, this.intervalMs);
  }

  stop() {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
      logger.info("worker_stopped", { workerId: this.id });
    }
  }
}

module.exports = { Worker, processJob };
