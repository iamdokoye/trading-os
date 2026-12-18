import { crc32, deflateRawSync } from "node:zlib";
import { config } from "./config.js";
import { dbPool } from "./db.js";
import { classifySleeveBucket } from "./dashboard.js";

export type SingleExportDataset =
  | "positions"
  | "fills"
  | "events"
  | "audits"
  | "predictions"
  | "snapshots"
  | "risk";

export type ExportDataset = SingleExportDataset | "all";

export type ExportFormat = "csv" | "tsv" | "json" | "jsonl";

export const SINGLE_EXPORT_DATASETS: ReadonlyArray<SingleExportDataset> = [
  "positions",
  "fills",
  "events",
  "audits",
  "predictions",
  "snapshots",
  "risk",
];

export const EXPORT_DATASETS: ReadonlyArray<{ key: ExportDataset; label: string }> = [
  { key: "all", label: "All Datasets (ZIP / Bundle)" },
  { key: "positions", label: "Trades (Positions)" },
  { key: "fills", label: "Paper Fills & Latency" },
  { key: "events", label: "Position Lifecycle Events" },
  { key: "audits", label: "Gatekeeper Audits" },
  { key: "predictions", label: "Shield Predictions" },
  { key: "snapshots", label: "Token Snapshots (max 50k)" },
  { key: "risk", label: "Risk Engine Events" },
];

export const EXPORT_FORMATS: ReadonlyArray<ExportFormat> = ["csv", "tsv", "json", "jsonl"];

const MAX_EXPORT_ROWS = 50_000;

export interface ParsedExportWindow {
  label: string;
  since: Date | null;
  until: Date | null;
}

export function normalizeDataset(raw: string | null | undefined): ExportDataset {
  const s = (raw || "").trim().toLowerCase();
  if (s === "all" || s === "bundle" || s === "everything") return "all";
  if (s === "trades" || s === "position" || s === "positions") return "positions";
  if (s === "fill" || s === "fills" || s === "paper_fills") return "fills";
  if (s === "event" || s === "events" || s === "position_events") return "events";
  if (s === "audit" || s === "audits" || s === "gatekeeper" || s === "gatekeeper_audits") return "audits";
  if (s === "pred" || s === "preds" || s === "prediction" || s === "predictions" || s === "shield") {
    return "predictions";
  }
  if (s === "snap" || s === "snaps" || s === "snapshot" || s === "snapshots") return "snapshots";
  if (s === "risk" || s === "risk_events") return "risk";
  throw new Error(
    `Unknown dataset "${raw}". Expected one of: all, positions, fills, events, audits, predictions, snapshots, risk.`
  );
}

export function normalizeFormat(raw: string | null | undefined): ExportFormat {
  const s = (raw || "csv").trim().toLowerCase();
  if (s === "csv" || s === "tsv" || s === "json" || s === "jsonl") return s;
  throw new Error(`Unknown format "${raw}". Expected one of: csv, tsv, json, jsonl.`);
}

/**
 * Parses a relative window ("24h", "1d", "3d", "7d", "1w", "2w", "30d", "90d", "all")
 * or explicit `from` / `to` ISO dates into UTC bounds.
 */
export function parseExportWindow(
  windowRaw: string | null | undefined,
  fromRaw?: string | null,
  toRaw?: string | null,
  now: Date = new Date()
): ParsedExportWindow {
  if (fromRaw || toRaw) {
    let since: Date | null = null;
    let until: Date | null = null;
    if (fromRaw) {
      const d = new Date(fromRaw.length === 10 ? `${fromRaw}T00:00:00.000Z` : fromRaw);
      if (!Number.isFinite(d.getTime())) throw new Error(`Invalid 'from' date: ${fromRaw}`);
      since = d;
    }
    if (toRaw) {
      const d = new Date(toRaw.length === 10 ? `${toRaw}T23:59:59.999Z` : toRaw);
      if (!Number.isFinite(d.getTime())) throw new Error(`Invalid 'to' date: ${toRaw}`);
      until = d;
    }
    if (since && until && since > until) {
      throw new Error("'from' date must be before 'to' date.");
    }
    const label = `${fromRaw || "start"}_to_${toRaw || "now"}`;
    return { label, since, until };
  }

  const w = (windowRaw || "7d").trim().toLowerCase();
  if (w === "all" || w === "full" || w === "ever") {
    return { label: "all", since: null, until: null };
  }
  const m = w.match(/^(\d+)([hdwmy])$/);
  if (!m) {
    throw new Error(
      `Invalid window "${windowRaw}". Use e.g. 24h, 1d, 3d, 7d, 1w, 2w, 30d, 90d, or all.`
    );
  }
  const n = Math.max(1, Number(m[1]));
  const unit = m[2];
  const hoursMap: Record<string, number> = {
    h: 1,
    d: 24,
    w: 24 * 7,
    m: 24 * 30,
    y: 24 * 365,
  };
  const ms = Math.min(3650 * 24, n * hoursMap[unit]) * 3600_000;
  return {
    label: w,
    since: new Date(now.getTime() - ms),
    until: null,
  };
}

function serializeCell(val: unknown): string {
  if (val === null || val === undefined) return "";
  if (val instanceof Date) return val.toISOString();
  if (typeof val === "object") return JSON.stringify(val);
  return String(val);
}

/**
 * Escapes a single cell for CSV/TSV (RFC 4180) and neutralizes spreadsheet formula injection
 * on non-numeric strings starting with =, +, -, @, tab, or CR.
 */
function formatDelimitedCell(val: unknown, delimiter: "," | "\t"): string {
  if (val === null || val === undefined) return "";
  if (typeof val === "number" || typeof val === "boolean") return String(val);
  let str = serializeCell(val);
  if (/^[=+\-@\t\r]/.test(str) && !/^-?\d+(\.\d+)?([eE][+-]?\d+)?$/.test(str)) {
    str = `'${str}`;
  }
  const needsQuotes =
    str.includes(delimiter) || str.includes('"') || str.includes("\n") || str.includes("\r");
  if (!needsQuotes) return str;
  return `"${str.replaceAll('"', '""')}"`;
}

export function serializeRows(
  rows: Array<Record<string, unknown>>,
  columns: string[],
  format: ExportFormat,
  meta: { dataset: ExportDataset; window: string; cohort: string }
): { body: string; contentType: string; ext: string } {
  const effectiveCols =
    columns.length > 0 ? columns : rows.length > 0 ? Object.keys(rows[0]) : [];

  if (format === "json") {
    return {
      body: JSON.stringify(
        {
          dataset: meta.dataset,
          window: meta.window,
          cohort: meta.cohort,
          count: rows.length,
          exportedAt: new Date().toISOString(),
          rows,
        },
        null,
        2
      ),
      contentType: "application/json; charset=utf-8",
      ext: "json",
    };
  }

  if (format === "jsonl") {
    return {
      body: rows.map((r) => JSON.stringify(r)).join("\n") + (rows.length > 0 ? "\n" : ""),
      contentType: "application/x-ndjson; charset=utf-8",
      ext: "jsonl",
    };
  }

  const delimiter: "," | "\t" = format === "tsv" ? "\t" : ",";
  const lines = [effectiveCols.map((c) => formatDelimitedCell(c, delimiter)).join(delimiter)];
  for (const row of rows) {
    lines.push(effectiveCols.map((c) => formatDelimitedCell(row[c], delimiter)).join(delimiter));
  }
  return {
    body: lines.join("\n") + "\n",
    contentType:
      format === "tsv" ? "text/tab-separated-values; charset=utf-8" : "text/csv; charset=utf-8",
    ext: format,
  };
}

function buildTimeClause(
  colExpr: string,
  win: ParsedExportWindow,
  params: unknown[]
): string {
  const parts: string[] = [];
  if (win.since) {
    params.push(win.since.toISOString());
    parts.push(`${colExpr} >= $${params.length}::timestamptz`);
  }
  if (win.until) {
    params.push(win.until.toISOString());
    parts.push(`${colExpr} <= $${params.length}::timestamptz`);
  }
  return parts.length > 0 ? parts.join(" AND ") : "TRUE";
}

/**
 * Builds a standard deflated ZIP archive in memory (zero external dependencies).
 */
export function buildZipArchive(entries: Array<{ name: string; data: Buffer }>): Buffer {
  const localParts: Buffer[] = [];
  const centralParts: Buffer[] = [];
  let offset = 0;

  for (const entry of entries) {
    const nameBuf = Buffer.from(entry.name, "utf8");
    const raw = entry.data;
    const compressed = deflateRawSync(raw);
    const crc = crc32(raw) >>> 0;

    const localHeader = Buffer.alloc(30);
    localHeader.writeUInt32LE(0x04034b50, 0);
    localHeader.writeUInt16LE(20, 4); // version needed
    localHeader.writeUInt16LE(0x0800, 6); // UTF-8 flag
    localHeader.writeUInt16LE(8, 8); // deflate
    localHeader.writeUInt16LE(0, 10);
    localHeader.writeUInt16LE(0, 12);
    localHeader.writeUInt32LE(crc, 14);
    localHeader.writeUInt32LE(compressed.length, 18);
    localHeader.writeUInt32LE(raw.length, 22);
    localHeader.writeUInt16LE(nameBuf.length, 26);
    localHeader.writeUInt16LE(0, 28);

    localParts.push(localHeader, nameBuf, compressed);

    const centralHeader = Buffer.alloc(46);
    centralHeader.writeUInt32LE(0x02014b50, 0);
    centralHeader.writeUInt16LE(20, 4);
    centralHeader.writeUInt16LE(20, 6);
    centralHeader.writeUInt16LE(0x0800, 8);
    centralHeader.writeUInt16LE(8, 10);
    centralHeader.writeUInt16LE(0, 12);
    centralHeader.writeUInt16LE(0, 14);
    centralHeader.writeUInt32LE(crc, 16);
    centralHeader.writeUInt32LE(compressed.length, 20);
    centralHeader.writeUInt32LE(raw.length, 24);
    centralHeader.writeUInt16LE(nameBuf.length, 28);
    centralHeader.writeUInt16LE(0, 30);
    centralHeader.writeUInt16LE(0, 32);
    centralHeader.writeUInt16LE(0, 34);
    centralHeader.writeUInt16LE(0, 36);
    centralHeader.writeUInt32LE(0, 38);
    centralHeader.writeUInt32LE(offset, 42);

    centralParts.push(centralHeader, nameBuf);
    offset += localHeader.length + nameBuf.length + compressed.length;
  }

  const centralDir = Buffer.concat(centralParts);
  const eocd = Buffer.alloc(22);
  eocd.writeUInt32LE(0x06054b50, 0);
  eocd.writeUInt16LE(0, 4);
  eocd.writeUInt16LE(0, 6);
  eocd.writeUInt16LE(entries.length, 8);
  eocd.writeUInt16LE(entries.length, 10);
  eocd.writeUInt32LE(centralDir.length, 12);
  eocd.writeUInt32LE(offset, 16);
  eocd.writeUInt16LE(0, 20);

  return Buffer.concat([...localParts, centralDir, eocd]);
}

export interface ExportResult {
  dataset: ExportDataset;
  format: ExportFormat;
  window: string;
  cohort: string;
  count: number;
  filename: string;
  contentType: string;
  body: string | Buffer;
}

async function fetchDatasetRows(
  dataset: SingleExportDataset,
  win: ParsedExportWindow,
  cohort: string
): Promise<{ rows: Array<Record<string, unknown>>; columns: string[] }> {
  const useCohortFilter = cohort !== "all";
  const params: unknown[] = [];
  let sql = "";
  let columns: string[] = [];

  if (dataset === "positions") {
    const timeWhere = buildTimeClause("opened_at", win, params);
    let cohortWhere = "TRUE";
    if (useCohortFilter) {
      params.push(cohort);
      cohortWhere = `cohort = $${params.length}`;
    }
    sql = `
      SELECT
        id, cohort, mode, strategy, status, symbol, mint_address, pool_address, venue,
        opened_at, closed_at,
        ROUND(EXTRACT(EPOCH FROM (COALESCE(closed_at, NOW()) - opened_at)) / 60.0, 2)::float AS hold_minutes,
        entry_sol::float, realized_sol::float,
        ROUND((realized_sol - entry_sol)::numeric, 6)::float AS pnl_sol,
        net_pnl_pct::float, remaining_pct::float,
        entry_price_usd::float, peak_price_usd::float, last_price_usd::float,
        entry_liquidity_usd::float, peak_liquidity_usd::float, last_liquidity_usd::float,
        tp1_taken, tp2_taken, exit_reason, exit_metrics
      FROM positions
      WHERE ${timeWhere} AND ${cohortWhere}
      ORDER BY opened_at DESC
      LIMIT ${MAX_EXPORT_ROWS}
    `;
    columns = [
      "id",
      "cohort",
      "mode",
      "strategy",
      "sleeve_bucket",
      "status",
      "symbol",
      "mint_address",
      "pool_address",
      "venue",
      "opened_at",
      "closed_at",
      "hold_minutes",
      "entry_sol",
      "realized_sol",
      "pnl_sol",
      "net_pnl_pct",
      "remaining_pct",
      "entry_price_usd",
      "peak_price_usd",
      "last_price_usd",
      "entry_liquidity_usd",
      "peak_liquidity_usd",
      "last_liquidity_usd",
      "tp1_taken",
      "tp2_taken",
      "exit_reason",
      "exit_metrics",
    ];
  } else if (dataset === "fills") {
    const timeWhere = buildTimeClause("pf.trigger_at", win, params);
    let cohortWhere = "TRUE";
    if (useCohortFilter) {
      params.push(cohort, config.cohort);
      cohortWhere = `(p.cohort = $${params.length - 1} OR (pf.position_id IS NULL AND $${params.length - 1} = $${params.length}))`;
    }
    sql = `
      SELECT
        pf.id, pf.position_id, p.cohort, p.symbol, pf.mint_address, pf.strategy, pf.side,
        pf.sol_amount::float, pf.trigger_at,
        pf.price_t0_usd::float, pf.price_t5s_usd::float, pf.price_t15s_usd::float,
        pf.liquidity_usd::float, pf.jupiter_quoted_impact_pct::float,
        pf.cp_modeled_impact_pct::float, pf.latency_drift_5s_pct::float,
        pf.latency_drift_15s_pct::float, pf.fill_ok, pf.notes
      FROM paper_fills pf
      LEFT JOIN positions p ON p.id = pf.position_id
      WHERE ${timeWhere} AND ${cohortWhere}
      ORDER BY pf.trigger_at DESC
      LIMIT ${MAX_EXPORT_ROWS}
    `;
    columns = [
      "id",
      "position_id",
      "cohort",
      "symbol",
      "mint_address",
      "strategy",
      "side",
      "sol_amount",
      "trigger_at",
      "price_t0_usd",
      "price_t5s_usd",
      "price_t15s_usd",
      "liquidity_usd",
      "jupiter_quoted_impact_pct",
      "cp_modeled_impact_pct",
      "latency_drift_5s_pct",
      "latency_drift_15s_pct",
      "fill_ok",
      "notes",
    ];
  } else if (dataset === "events") {
    const timeWhere = buildTimeClause("pe.event_at", win, params);
    let cohortWhere = "TRUE";
    if (useCohortFilter) {
      params.push(cohort);
      cohortWhere = `p.cohort = $${params.length}`;
    }
    sql = `
      SELECT
        pe.id, pe.position_id, p.cohort, p.symbol, p.mint_address, p.strategy,
        pe.event_at, pe.event_type, pe.sold_pct::float, pe.price_usd::float,
        pe.liquidity_usd::float, pe.sol_value::float, pe.reason, pe.metrics
      FROM position_events pe
      LEFT JOIN positions p ON p.id = pe.position_id
      WHERE ${timeWhere} AND ${cohortWhere}
      ORDER BY pe.event_at DESC
      LIMIT ${MAX_EXPORT_ROWS}
    `;
    columns = [
      "id",
      "position_id",
      "cohort",
      "symbol",
      "mint_address",
      "strategy",
      "event_at",
      "event_type",
      "sold_pct",
      "price_usd",
      "liquidity_usd",
      "sol_value",
      "reason",
      "metrics",
    ];
  } else if (dataset === "audits") {
    const timeWhere = buildTimeClause("ga.audited_at", win, params);
    sql = `
      SELECT
        ga.id, ga.mint_address, tt.symbol, ga.pool_address, ga.source, ga.passed,
        ga.price_usd_at_audit::float, ga.liquidity_usd_at_audit::float,
        ga.failure_flags, ga.warning_flags, ga.latency_ms, ga.audited_at
      FROM gatekeeper_audits ga
      LEFT JOIN tracked_tokens tt ON tt.mint_address = ga.mint_address
      WHERE ${timeWhere}
      ORDER BY ga.audited_at DESC
      LIMIT ${MAX_EXPORT_ROWS}
    `;
    columns = [
      "id",
      "mint_address",
      "symbol",
      "pool_address",
      "source",
      "passed",
      "price_usd_at_audit",
      "liquidity_usd_at_audit",
      "failure_flags",
      "warning_flags",
      "latency_ms",
      "audited_at",
    ];
  } else if (dataset === "predictions") {
    const timeWhere = buildTimeClause("sp.scored_at", win, params);
    sql = `
      SELECT
        sp.id, sp.mint_address, tt.symbol, sp.scored_at, sp.model_version, sp.context,
        sp.p_rug::float, sp.p_dump_5m::float, sp.p_winner_2x::float, sp.features
      FROM shield_predictions sp
      LEFT JOIN tracked_tokens tt ON tt.mint_address = sp.mint_address
      WHERE ${timeWhere}
      ORDER BY sp.scored_at DESC
      LIMIT ${MAX_EXPORT_ROWS}
    `;
    columns = [
      "id",
      "mint_address",
      "symbol",
      "scored_at",
      "model_version",
      "context",
      "p_rug",
      "p_dump_5m",
      "p_winner_2x",
      "features",
    ];
  } else if (dataset === "snapshots") {
    const timeWhere = buildTimeClause("ts.snapshot_at", win, params);
    sql = `
      SELECT
        ts.mint_address, tt.symbol, ts.snapshot_at, ts.pool_address, ts.venue,
        ts.price_usd::float, ts.liquidity_usd::float, ts.fdv_usd::float,
        ts.volume_1h_usd::float, ts.volume_5m_usd::float,
        ts.buys_5m, ts.sells_5m, ts.top_10_holder_percent::float, ts.gatekeeper_passed
      FROM token_snapshots ts
      LEFT JOIN tracked_tokens tt ON tt.mint_address = ts.mint_address
      WHERE ${timeWhere}
      ORDER BY ts.snapshot_at DESC
      LIMIT ${MAX_EXPORT_ROWS}
    `;
    columns = [
      "mint_address",
      "symbol",
      "snapshot_at",
      "pool_address",
      "venue",
      "price_usd",
      "liquidity_usd",
      "fdv_usd",
      "volume_1h_usd",
      "volume_5m_usd",
      "buys_5m",
      "sells_5m",
      "top_10_holder_percent",
      "gatekeeper_passed",
    ];
  } else {
    const timeWhere = buildTimeClause("created_at", win, params);
    sql = `
      SELECT id, created_at, mode, event_type, sleeve, details
      FROM risk_events
      WHERE ${timeWhere}
      ORDER BY created_at DESC
      LIMIT ${MAX_EXPORT_ROWS}
    `;
    columns = ["id", "created_at", "mode", "event_type", "sleeve", "details"];
  }

  const res = await dbPool.query<Record<string, unknown>>(sql, params);
  const rows =
    dataset === "positions"
      ? res.rows.map((r) => ({
          ...r,
          sleeve_bucket: classifySleeveBucket(String(r.strategy || "")),
        }))
      : res.rows;

  return { rows, columns };
}

export async function runDataExport(opts: {
  dataset?: string | null;
  format?: string | null;
  window?: string | null;
  from?: string | null;
  to?: string | null;
  cohort?: string | null;
}): Promise<ExportResult> {
  const dataset = normalizeDataset(opts.dataset || "positions");
  const format = normalizeFormat(opts.format || "csv");
  const win = parseExportWindow(opts.window, opts.from, opts.to);
  const cohort = (opts.cohort || "all").trim() || "all";

  const safeCohort = cohort.replace(/[^a-zA-Z0-9_-]/g, "_");
  const safeWin = win.label.replace(/[^a-zA-Z0-9_-]/g, "_");
  const dateTag = new Date().toISOString().slice(0, 10);

  if (dataset === "all") {
    const loaded = await Promise.all(
      SINGLE_EXPORT_DATASETS.map(async (ds) => ({
        ds,
        ...(await fetchDatasetRows(ds, win, cohort)),
      }))
    );
    const totalCount = loaded.reduce((s, x) => s + x.rows.length, 0);
    const counts = Object.fromEntries(loaded.map((x) => [x.ds, x.rows.length]));

    if (format === "json") {
      const body = JSON.stringify(
        {
          dataset: "all",
          window: win.label,
          cohort,
          totalCount,
          counts,
          exportedAt: new Date().toISOString(),
          datasets: Object.fromEntries(loaded.map((x) => [x.ds, x.rows])),
        },
        null,
        2
      );
      return {
        dataset,
        format,
        window: win.label,
        cohort,
        count: totalCount,
        filename: `trading-os_all_${safeCohort}_${safeWin}_${dateTag}.json`,
        contentType: "application/json; charset=utf-8",
        body,
      };
    }

    const entries: Array<{ name: string; data: Buffer }> = loaded.map((x) => {
      const s = serializeRows(x.rows, x.columns, format, {
        dataset: x.ds,
        window: win.label,
        cohort,
      });
      return { name: `${x.ds}.${s.ext}`, data: Buffer.from(s.body, "utf8") };
    });
    entries.push({
      name: "manifest.json",
      data: Buffer.from(
        JSON.stringify(
          {
            dataset: "all",
            format,
            window: win.label,
            cohort,
            totalCount,
            counts,
            exportedAt: new Date().toISOString(),
          },
          null,
          2
        ),
        "utf8"
      ),
    });

    return {
      dataset,
      format,
      window: win.label,
      cohort,
      count: totalCount,
      filename: `trading-os_all_${safeCohort}_${safeWin}_${dateTag}.zip`,
      contentType: "application/zip",
      body: buildZipArchive(entries),
    };
  }

  const { rows, columns } = await fetchDatasetRows(dataset, win, cohort);
  const serialized = serializeRows(rows, columns, format, {
    dataset,
    window: win.label,
    cohort,
  });
  const filename = `trading-os_${dataset}_${safeCohort}_${safeWin}_${dateTag}.${serialized.ext}`;

  return {
    dataset,
    format,
    window: win.label,
    cohort,
    count: rows.length,
    filename,
    contentType: serialized.contentType,
    body: serialized.body,
  };
}
