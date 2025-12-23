const WINDOW_MS = 60 * 1000;
const MAX_JOBS_PER_WINDOW = 10;

class RateLimiter {
  constructor() {
    this.windows = new Map();
  }

  allow(tenantId) {
    const now = Date.now();
    const window = this.windows.get(tenantId) || [];
    const fresh = window.filter((t) => now - t < WINDOW_MS);
    if (fresh.length >= MAX_JOBS_PER_WINDOW) {
      this.windows.set(tenantId, fresh);
      return false;
    }
    fresh.push(now);
    this.windows.set(tenantId, fresh);
    return true;
  }
}

module.exports = { RateLimiter, MAX_JOBS_PER_WINDOW, WINDOW_MS };
