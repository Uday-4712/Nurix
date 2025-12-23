const { db } = require("./db");

const metricQuery = `
SELECT
  SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending,
  SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END) AS running,
  SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed,
  SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed,
  SUM(CASE WHEN status = 'dead_letter' THEN 1 ELSE 0 END) AS dead_letter,
  SUM(CASE WHEN attempts > 1 THEN attempts - 1 ELSE 0 END) AS retries
FROM jobs;
`;

function getMetrics() {
  const row = db.prepare(metricQuery).get();
  return {
    pending: row.pending || 0,
    running: row.running || 0,
    completed: row.completed || 0,
    failed: row.failed || 0,
    deadLetter: row.dead_letter || 0,
    retries: row.retries || 0,
    total:
      (row.pending || 0) +
      (row.running || 0) +
      (row.completed || 0) +
      (row.failed || 0) +
      (row.dead_letter || 0),
  };
}

module.exports = { getMetrics };
