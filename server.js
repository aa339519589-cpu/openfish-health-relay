import crypto from "node:crypto";
import http from "node:http";
import pg from "pg";

const { Pool } = pg;

const PORT = Number(process.env.PORT || 10000);
const DATABASE_URL = process.env.DATABASE_URL || "";
const INGEST_TOKEN = (process.env.INGEST_TOKEN || "").trim();
const READ_TOKEN = (process.env.READ_TOKEN || "").trim();
const TIMEZONE = (process.env.TIMEZONE || "Asia/Shanghai").trim();
const MAX_BODY_BYTES = Number(process.env.MAX_BODY_BYTES || 15 * 1024 * 1024);

if (!DATABASE_URL) {
  console.error("FATAL: DATABASE_URL is required");
  process.exit(1);
}
if (!INGEST_TOKEN || !READ_TOKEN) {
  console.error("FATAL: INGEST_TOKEN and READ_TOKEN are required");
  process.exit(1);
}

const useSsl =
  process.env.PGSSLMODE !== "disable" &&
  !DATABASE_URL.includes("localhost") &&
  !DATABASE_URL.includes("127.0.0.1") &&
  !DATABASE_URL.includes(".internal");

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: useSsl ? { rejectUnauthorized: false } : false,
  max: 5,
  idleTimeoutMillis: 30000,
});

const dateFmt = new Intl.DateTimeFormat("en-CA", {
  timeZone: TIMEZONE,
  year: "numeric",
  month: "2-digit",
  day: "2-digit",
});

function toLocalDate(iso) {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return null;
  return dateFmt.format(d); // YYYY-MM-DD
}

function todayLocalDate() {
  return dateFmt.format(new Date());
}

function addDays(dateStr, delta) {
  const [y, m, d] = dateStr.split("-").map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d + delta));
  return dt.toISOString().slice(0, 10);
}

function safeEqual(a, b) {
  if (!a || !b) return false;
  const bufA = Buffer.from(a);
  const bufB = Buffer.from(b);
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

function extractBearer(req, url) {
  const auth = req.headers.authorization || "";
  if (auth.toLowerCase().startsWith("bearer ")) return auth.slice(7).trim();
  const apiKey = req.headers["x-api-key"] || req.headers["x-health-token"];
  if (typeof apiKey === "string" && apiKey.trim()) return apiKey.trim();
  const qTok = url.searchParams.get("token");
  if (qTok && qTok.trim()) return qTok.trim();
  return "";
}

function sendJson(res, status, obj) {
  const body = Buffer.from(JSON.stringify(obj), "utf8");
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": body.length,
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  res.end(body);
}

function readJsonBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on("data", (chunk) => {
      total += chunk.length;
      if (total > MAX_BODY_BYTES) {
        reject(Object.assign(new Error("Payload too large"), { status: 413 }));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => {
      try {
        const text = Buffer.concat(chunks).toString("utf8");
        resolve(JSON.parse(text));
      } catch {
        reject(Object.assign(new Error("Invalid JSON body"), { status: 400 }));
      }
    });
    req.on("error", reject);
  });
}

function roundOpt(v, digits = 1) {
  if (v === null || v === undefined || !Number.isFinite(Number(v))) return null;
  const f = 10 ** digits;
  return Math.round(Number(v) * f) / f;
}

function numOpt(v) {
  if (v === null || v === undefined || v === "" || typeof v === "boolean") return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

async function initDb() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS workouts (
      id TEXT PRIMARY KEY,
      type TEXT NOT NULL,
      start_time TIMESTAMPTZ NOT NULL,
      end_time TIMESTAMPTZ NOT NULL,
      local_date DATE NOT NULL,
      duration_min DOUBLE PRECISION,
      active_kcal DOUBLE PRECISION,
      distance_km DOUBLE PRECISION,
      avg_hr DOUBLE PRECISION,
      max_hr DOUBLE PRECISION,
      source TEXT,
      deleted BOOLEAN NOT NULL DEFAULT FALSE,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_workouts_date ON workouts (local_date) WHERE NOT deleted;
    CREATE INDEX IF NOT EXISTS idx_workouts_updated ON workouts (updated_at);

    CREATE TABLE IF NOT EXISTS metrics (
      id TEXT PRIMARY KEY,
      name TEXT NOT NULL,
      units TEXT,
      sample_start TIMESTAMPTZ NOT NULL,
      sample_end TIMESTAMPTZ,
      local_date DATE NOT NULL,
      qty DOUBLE PRECISION NOT NULL,
      source TEXT,
      deleted BOOLEAN NOT NULL DEFAULT FALSE,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_metrics_date_name ON metrics (local_date, name) WHERE NOT deleted;
    CREATE INDEX IF NOT EXISTS idx_metrics_updated ON metrics (updated_at);

    CREATE TABLE IF NOT EXISTS sleep_samples (
      id TEXT PRIMARY KEY,
      start_time TIMESTAMPTZ NOT NULL,
      end_time TIMESTAMPTZ NOT NULL,
      local_date DATE NOT NULL,
      stage TEXT NOT NULL,
      source TEXT,
      deleted BOOLEAN NOT NULL DEFAULT FALSE,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_sleep_date ON sleep_samples (local_date) WHERE NOT deleted;
    CREATE INDEX IF NOT EXISTS idx_sleep_updated ON sleep_samples (updated_at);

    CREATE TABLE IF NOT EXISTS sync_log (
      id BIGSERIAL PRIMARY KEY,
      received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
      schema_name TEXT,
      app_version TEXT,
      workouts_upserted INT NOT NULL DEFAULT 0,
      metrics_upserted INT NOT NULL DEFAULT 0,
      sleep_upserted INT NOT NULL DEFAULT 0,
      deleted_applied INT NOT NULL DEFAULT 0,
      is_test BOOLEAN NOT NULL DEFAULT FALSE
    );
  `);
  console.log("Database schema initialized");
}

function mergeIntervalsMs(intervals) {
  if (!intervals.length) return [];
  const sorted = [...intervals].sort((a, b) => a[0] - b[0]);
  const out = [sorted[0]];
  for (let i = 1; i < sorted.length; i++) {
    const prev = out[out.length - 1];
    const curr = sorted[i];
    if (curr[0] <= prev[1]) {
      if (curr[1] > prev[1]) prev[1] = curr[1];
    } else {
      out.push(curr);
    }
  }
  return out;
}

function totalMinutes(intervals) {
  const merged = mergeIntervalsMs(intervals);
  const ms = merged.reduce((acc, [s, e]) => acc + Math.max(0, e - s), 0);
  return ms / 60000;
}

function pickBestSourceTotal(rows) {
  if (!rows.length) return { total: null, source: null };
  const bySource = new Map();
  for (const r of rows) {
    const src = (r.source || "unknown").trim();
    bySource.set(src, (bySource.get(src) || 0) + Number(r.qty));
  }
  // Prefer Apple Watch if present to avoid double counting iPhone + Watch; otherwise max source sum.
  let bestSrc = null;
  let bestVal = -Infinity;
  const watchEntries = [...bySource.entries()].filter(([k]) => /watch/i.test(k));
  const candidates = watchEntries.length ? watchEntries : [...bySource.entries()];
  for (const [src, sum] of candidates) {
    if (sum > bestVal) {
      bestVal = sum;
      bestSrc = src;
    }
  }
  return { total: bestVal, source: bestSrc };
}

async function handleIngest(payload) {
  const schemaName = typeof payload.schema === "string" ? payload.schema.slice(0, 80) : "unknown";
  const appVersion =
    payload.app && typeof payload.app.version === "string"
      ? payload.app.version.slice(0, 60)
      : null;

  // Handle "Send test" button from Actually Free Health Data without polluting DB
  if (payload.test === true) {
    await pool.query(
      `INSERT INTO sync_log (schema_name, app_version, is_test) VALUES ($1, $2, TRUE)`,
      [schemaName, appVersion]
    );
    return { ok: true, test: true, schema: schemaName, message: "Test payload received and verified" };
  }

  const workouts = Array.isArray(payload.workouts) ? payload.workouts : [];
  const metrics = Array.isArray(payload.metrics) ? payload.metrics : [];
  const sleep = Array.isArray(payload.sleep) ? payload.sleep : [];
  const deleted = Array.isArray(payload.deleted) ? payload.deleted : [];

  const client = await pool.connect();
  let workoutsUpserted = 0;
  let metricsUpserted = 0;
  let sleepUpserted = 0;
  let deletedApplied = 0;

  try {
    await client.query("BEGIN");

    // 1. Upsert workouts (dedupe by HealthKit UUID; deliberately omit GPS route coordinates)
    for (const w of workouts) {
      if (!w || typeof w !== "object" || typeof w.id !== "string" || !w.id.trim()) continue;
      const start = w.start;
      const end = w.end || w.start;
      const localDate = toLocalDate(start);
      if (!localDate) continue;
      await client.query(
        `INSERT INTO workouts (
          id, type, start_time, end_time, local_date, duration_min,
          active_kcal, distance_km, avg_hr, max_hr, source, deleted, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,FALSE,NOW())
        ON CONFLICT (id) DO UPDATE SET
          type = EXCLUDED.type,
          start_time = EXCLUDED.start_time,
          end_time = EXCLUDED.end_time,
          local_date = EXCLUDED.local_date,
          duration_min = EXCLUDED.duration_min,
          active_kcal = EXCLUDED.active_kcal,
          distance_km = EXCLUDED.distance_km,
          avg_hr = EXCLUDED.avg_hr,
          max_hr = EXCLUDED.max_hr,
          source = EXCLUDED.source,
          deleted = FALSE,
          updated_at = NOW()`,
        [
          w.id.trim(),
          String(w.type || "Workout").slice(0, 100),
          start,
          end,
          localDate,
          numOpt(w.durationMin),
          numOpt(w.activeKcal),
          numOpt(w.distanceKm),
          numOpt(w.avgHr),
          numOpt(w.maxHr),
          w.source ? String(w.source).slice(0, 120) : null,
        ]
      );
      workoutsUpserted++;
    }

    // 2. Upsert metrics series (dedupe by HealthKit UUID)
    for (const series of metrics) {
      if (!series || typeof series !== "object" || typeof series.name !== "string") continue;
      const name = series.name.trim().toLowerCase().slice(0, 80);
      const units = series.units ? String(series.units).slice(0, 32) : null;
      const data = Array.isArray(series.data) ? series.data : [];
      for (const s of data) {
        if (!s || typeof s !== "object" || typeof s.id !== "string" || !s.id.trim()) continue;
        const qty = numOpt(s.qty);
        if (qty === null) continue;
        const localDate = toLocalDate(s.date);
        if (!localDate) continue;
        await client.query(
          `INSERT INTO metrics (
            id, name, units, sample_start, sample_end, local_date, qty, source, deleted, updated_at
          ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,FALSE,NOW())
          ON CONFLICT (id) DO UPDATE SET
            name = EXCLUDED.name,
            units = EXCLUDED.units,
            sample_start = EXCLUDED.sample_start,
            sample_end = EXCLUDED.sample_end,
            local_date = EXCLUDED.local_date,
            qty = EXCLUDED.qty,
            source = EXCLUDED.source,
            deleted = FALSE,
            updated_at = NOW()`,
          [
            s.id.trim(),
            name,
            units,
            s.date,
            s.end || null,
            localDate,
            qty,
            s.source ? String(s.source).slice(0, 120) : null,
          ]
        );
        metricsUpserted++;
      }
    }

    // 3. Upsert sleep samples (dedupe by HealthKit UUID; assign to wake-up local_date)
    for (const sl of sleep) {
      if (!sl || typeof sl !== "object" || typeof sl.id !== "string" || !sl.id.trim()) continue;
      const start = sl.start;
      const end = sl.end;
      const localDate = toLocalDate(end || start);
      if (!localDate) continue;
      await client.query(
        `INSERT INTO sleep_samples (
          id, start_time, end_time, local_date, stage, source, deleted, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,FALSE,NOW())
        ON CONFLICT (id) DO UPDATE SET
          start_time = EXCLUDED.start_time,
          end_time = EXCLUDED.end_time,
          local_date = EXCLUDED.local_date,
          stage = EXCLUDED.stage,
          source = EXCLUDED.source,
          deleted = FALSE,
          updated_at = NOW()`,
        [
          sl.id.trim(),
          start,
          end,
          localDate,
          String(sl.stage || "asleep").slice(0, 40),
          sl.source ? String(sl.source).slice(0, 120) : null,
        ]
      );
      sleepUpserted++;
    }

    // 4. Honor deletions reported by Apple Health
    for (const del of deleted) {
      if (!del || typeof del !== "object" || typeof del.id !== "string" || !del.id.trim()) continue;
      const delType = String(del.type || "").trim().toLowerCase();
      const delId = del.id.trim();
      let res;
      if (delType === "workouts" || delType === "workout") {
        res = await client.query(
          `UPDATE workouts SET deleted = TRUE, updated_at = NOW() WHERE id = $1 AND NOT deleted`,
          [delId]
        );
      } else if (delType === "sleep_analysis" || delType === "sleep") {
        res = await client.query(
          `UPDATE sleep_samples SET deleted = TRUE, updated_at = NOW() WHERE id = $1 AND NOT deleted`,
          [delId]
        );
      } else {
        res = await client.query(
          `UPDATE metrics SET deleted = TRUE, updated_at = NOW() WHERE id = $1 AND NOT deleted`,
          [delId]
        );
      }
      deletedApplied += res.rowCount || 0;
    }

    await client.query(
      `INSERT INTO sync_log (
        schema_name, app_version, workouts_upserted, metrics_upserted, sleep_upserted, deleted_applied, is_test
      ) VALUES ($1,$2,$3,$4,$5,$6,FALSE)`,
      [schemaName, appVersion, workoutsUpserted, metricsUpserted, sleepUpserted, deletedApplied]
    );

    await client.query("COMMIT");
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }

  return {
    ok: true,
    schema: schemaName,
    batch: payload.batch || null,
    upserted: {
      workouts: workoutsUpserted,
      metrics: metricsUpserted,
      sleep: sleepUpserted,
    },
    deleted: deletedApplied,
  };
}

function summarizeDay(dateStr, dayWorkouts, dayMetrics, daySleep) {
  // Sleep stage interval merging (dedupes overlapping iPhone/Watch segments)
  const stageBuckets = { deep: [], rem: [], core: [], awake: [], inBed: [], asleep: [] };
  const asleepIntervals = [];
  for (const sl of daySleep) {
    const s = new Date(sl.start_time).getTime();
    const e = new Date(sl.end_time).getTime();
    if (!Number.isFinite(s) || !Number.isFinite(e) || e <= s) continue;
    const st = String(sl.stage || "").toLowerCase();
    if (st === "deep") {
      stageBuckets.deep.push([s, e]);
      asleepIntervals.push([s, e]);
    } else if (st === "rem") {
      stageBuckets.rem.push([s, e]);
      asleepIntervals.push([s, e]);
    } else if (st === "core" || st === "light") {
      stageBuckets.core.push([s, e]);
      asleepIntervals.push([s, e]);
    } else if (st === "awake") {
      stageBuckets.awake.push([s, e]);
    } else if (st === "inbed" || st === "in_bed") {
      stageBuckets.inBed.push([s, e]);
    } else {
      stageBuckets.asleep.push([s, e]);
      asleepIntervals.push([s, e]);
    }
  }

  const sleepTotalMin = asleepIntervals.length ? totalMinutes(asleepIntervals) : null;
  const mergedAsleep = mergeIntervalsMs(asleepIntervals);
  const sleepStart = mergedAsleep.length ? new Date(mergedAsleep[0][0]).toISOString() : null;
  const sleepEnd = mergedAsleep.length
    ? new Date(mergedAsleep[mergedAsleep.length - 1][1]).toISOString()
    : null;

  // Group metrics by name
  const byName = new Map();
  for (const m of dayMetrics) {
    if (!byName.has(m.name)) byName.set(m.name, []);
    byName.get(m.name).push(m);
  }

  const stepPick = pickBestSourceTotal(byName.get("step_count") || []);
  const energyPick = pickBestSourceTotal(byName.get("active_energy") || []);
  const exPick = pickBestSourceTotal(byName.get("apple_exercise_time") || []);

  const rhrRows = byName.get("resting_heart_rate") || [];
  const rhrAvg = rhrRows.length
    ? rhrRows.reduce((a, r) => a + Number(r.qty), 0) / rhrRows.length
    : null;

  const hrRows = byName.get("heart_rate") || [];
  const hrVals = hrRows.map((r) => Number(r.qty));
  const hrSummary = hrVals.length
    ? {
        min_bpm: roundOpt(Math.min(...hrVals), 1),
        avg_bpm: roundOpt(hrVals.reduce((a, b) => a + b, 0) / hrVals.length, 1),
        max_bpm: roundOpt(Math.max(...hrVals), 1),
        samples: hrVals.length,
      }
    : null;

  const hrvRows = byName.get("heart_rate_variability") || [];
  const hrvAvg = hrvRows.length
    ? hrvRows.reduce((a, r) => a + Number(r.qty), 0) / hrvRows.length
    : null;

  const weightRows = (byName.get("weight_body_mass") || []).sort(
    (a, b) => new Date(b.sample_start).getTime() - new Date(a.sample_start).getTime()
  );
  const weightKg = weightRows.length ? roundOpt(weightRows[0].qty, 2) : null;

  const workoutsOut = dayWorkouts
    .slice()
    .sort((a, b) => new Date(a.start_time).getTime() - new Date(b.start_time).getTime())
    .map((w) => ({
      id: w.id,
      type: w.type,
      start: new Date(w.start_time).toISOString(),
      end: new Date(w.end_time).toISOString(),
      duration_min: roundOpt(w.duration_min, 1),
      active_kcal: roundOpt(w.active_kcal, 1),
      distance_km: roundOpt(w.distance_km, 2),
      avg_hr_bpm: roundOpt(w.avg_hr, 1),
      max_hr_bpm: roundOpt(w.max_hr, 1),
      source: w.source || null,
    }));

  const workoutDistKm = workoutsOut.reduce((a, w) => a + (w.distance_km || 0), 0);

  return {
    date: dateStr,
    timezone: TIMEZONE,
    sleep: {
      total_min: sleepTotalMin !== null ? roundOpt(sleepTotalMin, 1) : null,
      total_hours: sleepTotalMin !== null ? roundOpt(sleepTotalMin / 60, 2) : null,
      in_bed_min: stageBuckets.inBed.length ? roundOpt(totalMinutes(stageBuckets.inBed), 1) : null,
      deep_min: stageBuckets.deep.length ? roundOpt(totalMinutes(stageBuckets.deep), 1) : null,
      rem_min: stageBuckets.rem.length ? roundOpt(totalMinutes(stageBuckets.rem), 1) : null,
      core_min: stageBuckets.core.length ? roundOpt(totalMinutes(stageBuckets.core), 1) : null,
      awake_min: stageBuckets.awake.length ? roundOpt(totalMinutes(stageBuckets.awake), 1) : null,
      start: sleepStart,
      end: sleepEnd,
    },
    activity: {
      steps: stepPick.total !== null ? Math.round(stepPick.total) : null,
      steps_source: stepPick.source,
      active_energy_kcal: energyPick.total !== null ? roundOpt(energyPick.total, 1) : null,
      exercise_minutes: exPick.total !== null ? roundOpt(exPick.total, 1) : null,
      workout_distance_km: workoutDistKm > 0 ? roundOpt(workoutDistKm, 2) : null,
    },
    vitals: {
      resting_hr_bpm: roundOpt(rhrAvg, 1),
      heart_rate: hrSummary,
      hrv_ms: roundOpt(hrvAvg, 1),
      weight_kg: weightKg,
    },
    workouts: workoutsOut,
    has_data:
      workoutsOut.length > 0 ||
      dayMetrics.length > 0 ||
      daySleep.length > 0,
  };
}

async function fetchRange(startDate, endDate) {
  const [wRes, mRes, sRes] = await Promise.all([
    pool.query(
      `SELECT id, type, start_time, end_time, local_date::text, duration_min, active_kcal, distance_km, avg_hr, max_hr, source
       FROM workouts WHERE NOT deleted AND local_date BETWEEN $1 AND $2`,
      [startDate, endDate]
    ),
    pool.query(
      `SELECT name, qty, sample_start, local_date::text, source
       FROM metrics WHERE NOT deleted AND local_date BETWEEN $1 AND $2`,
      [startDate, endDate]
    ),
    pool.query(
      `SELECT start_time, end_time, local_date::text, stage, source
       FROM sleep_samples WHERE NOT deleted AND local_date BETWEEN $1 AND $2`,
      [startDate, endDate]
    ),
  ]);

  const wMap = new Map();
  const mMap = new Map();
  const sMap = new Map();
  for (const r of wRes.rows) {
    if (!wMap.has(r.local_date)) wMap.set(r.local_date, []);
    wMap.get(r.local_date).push(r);
  }
  for (const r of mRes.rows) {
    if (!mMap.has(r.local_date)) mMap.set(r.local_date, []);
    mMap.get(r.local_date).push(r);
  }
  for (const r of sRes.rows) {
    if (!sMap.has(r.local_date)) sMap.set(r.local_date, []);
    sMap.get(r.local_date).push(r);
  }

  const dates = new Set([...wMap.keys(), ...mMap.keys(), ...sMap.keys()]);
  const sortedDates = [...dates].sort((a, b) => (a < b ? 1 : -1));
  return sortedDates.map((d) =>
    summarizeDay(d, wMap.get(d) || [], mMap.get(d) || [], sMap.get(d) || [])
  );
}

async function fetchStatus() {
  const [counts, lastSync] = await Promise.all([
    pool.query(`
      SELECT
        (SELECT COUNT(*)::int FROM workouts WHERE NOT deleted) AS workouts_count,
        (SELECT COUNT(*)::int FROM metrics WHERE NOT deleted) AS metrics_count,
        (SELECT COUNT(*)::int FROM sleep_samples WHERE NOT deleted) AS sleep_count,
        (SELECT GREATEST(
          COALESCE((SELECT MAX(local_date) FROM workouts WHERE NOT deleted), DATE '1900-01-01'),
          COALESCE((SELECT MAX(local_date) FROM metrics WHERE NOT deleted), DATE '1900-01-01'),
          COALESCE((SELECT MAX(local_date) FROM sleep_samples WHERE NOT deleted), DATE '1900-01-01')
        )::text) AS latest_date
    `),
    pool.query(
      `SELECT received_at, schema_name, app_version, workouts_upserted, metrics_upserted, sleep_upserted, deleted_applied, is_test
       FROM sync_log ORDER BY id DESC LIMIT 1`
    ),
  ]);
  const c = counts.rows[0];
  return {
    ok: true,
    timezone: TIMEZONE,
    counts: {
      workouts: c.workouts_count,
      metrics: c.metrics_count,
      sleep_samples: c.sleep_count,
    },
    latest_date: c.latest_date && c.latest_date !== "1900-01-01" ? c.latest_date : null,
    last_sync: lastSync.rows[0] || null,
  };
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    const path = url.pathname.replace(/\/+$/, "") || "/";

    // Public liveness check ONLY (zero health data exposed)
    if (req.method === "GET" && path === "/healthz") {
      return sendJson(res, 200, { ok: true, service: "openfish-health-relay" });
    }

    // Write endpoint: requires INGEST_TOKEN (write-only key for iPhone)
    if (req.method === "POST" && (path === "/api/health/ingest" || path === "/ingest")) {
      const tok = extractBearer(req, url);
      if (!safeEqual(tok, INGEST_TOKEN)) {
        return sendJson(res, 401, { ok: false, error: "Unauthorized" });
      }
      const payload = await readJsonBody(req);
      if (!payload || typeof payload !== "object" || Array.isArray(payload)) {
        return sendJson(res, 400, { ok: false, error: "JSON body must be an object" });
      }
      const result = await handleIngest(payload);
      return sendJson(res, 200, result);
    }

    // Read endpoints: require READ_TOKEN (separate read-only key for OpenFish)
    if (req.method === "GET" && path.startsWith("/api/health/")) {
      const tok = extractBearer(req, url);
      if (!safeEqual(tok, READ_TOKEN)) {
        return sendJson(res, 401, { ok: false, error: "Unauthorized" });
      }

      if (path === "/api/health/status") {
        return sendJson(res, 200, await fetchStatus());
      }

      if (path === "/api/health/summary") {
        const dateStr = (url.searchParams.get("date") || todayLocalDate()).trim();
        if (!/^\d{4}-\d{2}-\d{2}$/.test(dateStr)) {
          return sendJson(res, 400, { ok: false, error: "Invalid date format, expected YYYY-MM-DD" });
        }
        const rows = await fetchRange(dateStr, dateStr);
        const summary = rows[0] || null;
        return sendJson(res, 200, {
          ok: true,
          date: dateStr,
          found: Boolean(summary && summary.has_data),
          summary,
        });
      }

      if (path === "/api/health/recent") {
        const days = Math.max(1, Math.min(90, Number(url.searchParams.get("days") || 7) || 7));
        const endDate = todayLocalDate();
        const startDate = addDays(endDate, -(days - 1));
        const summaries = await fetchRange(startDate, endDate);
        const sleepVals = summaries.map((s) => s.sleep.total_min).filter((v) => v !== null);
        const stepVals = summaries.map((s) => s.activity.steps).filter((v) => v !== null);
        const rhrVals = summaries.map((s) => s.vitals.resting_hr_bpm).filter((v) => v !== null);
        const workoutCount = summaries.reduce((a, s) => a + s.workouts.length, 0);
        return sendJson(res, 200, {
          ok: true,
          days_requested: days,
          days_available: summaries.length,
          averages: {
            sleep_total_min: sleepVals.length
              ? roundOpt(sleepVals.reduce((a, b) => a + b, 0) / sleepVals.length, 1)
              : null,
            sleep_total_hours: sleepVals.length
              ? roundOpt(sleepVals.reduce((a, b) => a + b, 0) / sleepVals.length / 60, 2)
              : null,
            steps: stepVals.length
              ? Math.round(stepVals.reduce((a, b) => a + b, 0) / stepVals.length)
              : null,
            resting_hr_bpm: rhrVals.length
              ? roundOpt(rhrVals.reduce((a, b) => a + b, 0) / rhrVals.length, 1)
              : null,
            workout_count: workoutCount,
          },
          summaries,
        });
      }

      return sendJson(res, 404, { ok: false, error: "Not found" });
    }

    return sendJson(res, 404, { ok: false, error: "Not found" });
  } catch (err) {
    const status = err && typeof err.status === "number" ? err.status : 500;
    console.error("Request error:", err.message || err);
    return sendJson(res, status, {
      ok: false,
      error: status >= 500 ? "Internal server error" : err.message,
    });
  }
});

initDb()
  .then(() => {
    server.listen(PORT, "0.0.0.0", () => {
      console.log(`openfish-health-relay listening on :${PORT} (tz=${TIMEZONE})`);
    });
  })
  .catch((err) => {
    console.error("Failed to initialize database:", err);
    process.exit(1);
  });
