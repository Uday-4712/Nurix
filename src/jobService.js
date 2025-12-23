const { v4: uuidv4 } = require("uuid");
const { db } = require("./db");
const logger = require("./logger");

const CONCURRENCY_LIMIT = 5;
const DEFAULT_MAX_ATTEMPTS = 3;
const DEFAULT_LEASE_MS = 30000;

function nowMs() {
  return Date.now();
}

function parsePayload(payload) {
  try {
    return JSON.parse(payload);
  } catch (err) {
    return payload;
  }
}

function submitJob({ tenantId, payload, idempotencyKey, maxAttempts }) {
  const idemKey = idempotencyKey || null;
  if (idemKey) {
    const existing = db
      .prepare(
        "SELECT * FROM jobs WHERE tenant_id = ? AND idempotency_key = ? LIMIT 1"
      )
      .get(tenantId, idemKey);
    if (existing) {
      return existing;
    }
  }

  const job = {
    id: uuidv4(),
    tenant_id: tenantId,
    status: "pending",
    payload: JSON.stringify(payload),
    idempotency_key: idemKey,
    attempts: 0,
    max_attempts: maxAttempts || DEFAULT_MAX_ATTEMPTS,
    lease_expires_at: null,
    leased_by: null,
    created_at: nowMs(),
    updated_at: nowMs(),
    last_error: null,
    result: null,
    trace_id: uuidv4(),
  };

  const stmt = db.prepare(`
    INSERT INTO jobs (id, tenant_id, status, payload, idempotency_key, attempts, max_attempts, lease_expires_at, leased_by, created_at, updated_at, last_error, result, trace_id)
    VALUES (@id, @tenant_id, @status, @payload, @idempotency_key, @attempts, @max_attempts, @lease_expires_at, @leased_by, @created_at, @updated_at, @last_error, @result, @trace_id)
  `);
  stmt.run(job);
  logger.info("job_submitted", {
    jobId: job.id,
    tenantId,
    traceId: job.trace_id,
  });
  return job;
}

function getJob(id) {
  return db.prepare("SELECT * FROM jobs WHERE id = ?").get(id);
}

function listJobs({ status, tenantId } = {}) {
  if (tenantId && status) {
    return db
      .prepare(
        "SELECT * FROM jobs WHERE tenant_id = ? AND status = ? ORDER BY created_at DESC"
      )
      .all(tenantId, status);
  }
  if (tenantId) {
    return db
      .prepare(
        "SELECT * FROM jobs WHERE tenant_id = ? ORDER BY created_at DESC LIMIT 200"
      )
      .all(tenantId);
  }
  if (status) {
    return db
      .prepare("SELECT * FROM jobs WHERE status = ? ORDER BY created_at DESC")
      .all(status);
  }
  return db
    .prepare("SELECT * FROM jobs ORDER BY created_at DESC LIMIT 200")
    .all();
}

function reclaimExpiredLeases() {
  const now = nowMs();
  const result = db
    .prepare(
      "UPDATE jobs SET status = 'pending', lease_expires_at = NULL, leased_by = NULL, updated_at = ? WHERE status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?"
    )
    .run(now, now);
  if (result.changes) {
    logger.warn("reclaimed_leases", { count: result.changes });
  }
}

function leaseNextJob(workerId) {
  reclaimExpiredLeases();
  const dlqResult = db
    .prepare(
      `
      UPDATE jobs
      SET status = 'dead_letter',
          last_error = 'max attempts exceeded before lease',
          lease_expires_at = NULL,
          leased_by = NULL,
          updated_at = @now
      WHERE status = 'pending' AND attempts >= max_attempts
    `
    )
    .run({ now: nowMs() });
  if (dlqResult.changes) {
    logger.warn("job_dlq_max_attempts", { count: dlqResult.changes });
  }

  const leaseUntil = nowMs() + DEFAULT_LEASE_MS;

  const leaseTx = db.transaction(() => {
    const job = db
      .prepare(
        `
        SELECT *
        FROM jobs j
        WHERE j.status = 'pending'
          AND (j.lease_expires_at IS NULL OR j.lease_expires_at <= @now)
          AND (
            SELECT COUNT(*) FROM jobs r WHERE r.tenant_id = j.tenant_id AND r.status = 'running'
          ) < @limit
          AND j.attempts < j.max_attempts
        ORDER BY j.created_at ASC
        LIMIT 1
      `
      )
      .get({ now: nowMs(), limit: CONCURRENCY_LIMIT });

    if (!job) {
      return null;
    }

    const update = db
      .prepare(
        `
        UPDATE jobs
        SET status = 'running',
            attempts = attempts + 1,
            lease_expires_at = @leaseUntil,
            leased_by = @workerId,
            updated_at = @now
        WHERE id = @id AND status = 'pending'
      `
      )
      .run({ leaseUntil, workerId, now: nowMs(), id: job.id });

    if (!update.changes) {
      return null;
    }

    return {
      ...job,
      status: "running",
      attempts: job.attempts + 1,
      lease_expires_at: leaseUntil,
      leased_by: workerId,
    };
  });

  const leasedJob = leaseTx();
  if (leasedJob) {
    logger.info("job_leased", {
      jobId: leasedJob.id,
      tenantId: leasedJob.tenant_id,
      workerId,
      attempts: leasedJob.attempts,
      traceId: leasedJob.trace_id,
    });
  }
  return leasedJob;
}

function markCompleted(job, result, workerId) {
  const now = nowMs();
  const update = db
    .prepare(
      `
    UPDATE jobs
    SET status = 'completed',
        result = @result,
        lease_expires_at = NULL,
        leased_by = NULL,
        updated_at = @now,
        last_error = NULL
    WHERE id = @jobId
      AND status = 'running'
      AND leased_by = @workerId
      AND (lease_expires_at IS NULL OR lease_expires_at >= @now)
  `
    )
    .run({
      result: JSON.stringify(result || null),
      now,
      jobId: job.id,
      workerId: workerId || job.leased_by,
    });

  if (update.changes) {
    logger.info("job_completed", { jobId: job.id, result });
  } else {
    logger.warn("job_complete_stale", {
      jobId: job.id,
      workerId,
      reason: "lease expired or status changed",
    });
  }
}

function recordError(job, error) {
  db.prepare(
    `
    INSERT INTO job_errors (job_id, attempt, error, created_at)
    VALUES (@job_id, @attempt, @error, @created_at)
  `
  ).run({
    job_id: job.id,
    attempt: job.attempts,
    error: error?.message || String(error),
    created_at: nowMs(),
  });
}

function markFailed(job, error) {
  const now = nowMs();
  const remaining = job.max_attempts - job.attempts;
  recordError(job, error);
  if (remaining <= 0) {
    db.prepare(
      `
      UPDATE jobs
      SET status = 'dead_letter',
          last_error = @error,
          lease_expires_at = NULL,
          leased_by = NULL,
          updated_at = @now
      WHERE id = @id
    `
    ).run({ error: error?.message || String(error), now, id: job.id });
    logger.error("job_dlq", {
      jobId: job.id,
      tenantId: job.tenant_id,
      error: error?.message,
      traceId: job.trace_id,
    });
    return;
  }

  db.prepare(
    `
    UPDATE jobs
    SET status = 'pending',
        last_error = @error,
        lease_expires_at = NULL,
        leased_by = NULL,
        updated_at = @now
    WHERE id = @id AND status = 'running'
  `
  ).run({ error: error?.message || String(error), now, id: job.id });
  logger.warn("job_retry", {
    jobId: job.id,
    tenantId: job.tenant_id,
    remaining,
    traceId: job.trace_id,
  });
}

function countRunningForTenant(tenantId) {
  const row = db
    .prepare(
      "SELECT COUNT(*) as count FROM jobs WHERE tenant_id = ? AND status = 'running'"
    )
    .get(tenantId);
  return row.count;
}

module.exports = {
  submitJob,
  getJob,
  listJobs,
  leaseNextJob,
  markCompleted,
  markFailed,
  reclaimExpiredLeases,
  countRunningForTenant,
  CONCURRENCY_LIMIT,
  DEFAULT_LEASE_MS,
  DEFAULT_MAX_ATTEMPTS,
  parsePayload,
};
