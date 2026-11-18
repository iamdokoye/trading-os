/**
 * Ephemeral Telegram UI state: token sessions, pending prompts, idempotency locks, rate limiting.
 *
 * Backed by Redis (so state survives bot restarts and is TTL-bounded) with an in-memory fallback
 * so the bot degrades gracefully instead of failing when Redis is briefly unavailable.
 * The memory fallback is swept on an interval so it cannot grow without bound.
 */
import { redis } from "../db.js";
import type { GatekeeperReport } from "../gatekeeper.js";
import type { ResolvedToken } from "../parser.js";

const PREFIX = "tg:";

interface MemEntry {
  value: string;
  expiresAt: number;
}
const mem = new Map<string, MemEntry>();

const sweeper = setInterval(() => {
  const now = Date.now();
  for (const [k, v] of mem) if (v.expiresAt <= now) mem.delete(k);
}, 30_000);
sweeper.unref();

async function redisReady(): Promise<boolean> {
  try {
    if (redis.status === "wait") await redis.connect();
    return redis.status === "ready";
  } catch {
    return false;
  }
}

export async function kvSet(key: string, value: string, ttlSec: number): Promise<void> {
  const k = PREFIX + key;
  mem.set(k, { value, expiresAt: Date.now() + ttlSec * 1000 });
  if (await redisReady()) {
    try {
      await redis.set(k, value, "EX", ttlSec);
    } catch {
      /* memory copy already written */
    }
  }
}

export async function kvGet(key: string): Promise<string | null> {
  const k = PREFIX + key;
  if (await redisReady()) {
    try {
      const v = await redis.get(k);
      if (v !== null) return v;
    } catch {
      /* fall through to memory */
    }
  }
  const m = mem.get(k);
  if (m && m.expiresAt > Date.now()) return m.value;
  return null;
}

export async function kvDel(key: string): Promise<boolean> {
  const k = PREFIX + key;
  const hadMem = mem.delete(k);
  if (await redisReady()) {
    try {
      return (await redis.del(k)) > 0 || hadMem;
    } catch {
      /* ignore */
    }
  }
  return hadMem;
}

/**
 * Atomic "first caller wins" lock. Returns true if this call claimed the key.
 * Used to make buy/sell/panic taps idempotent: a double-tap or a Telegram retry within the TTL
 * cannot queue the same trade twice.
 */
export async function claimOnce(key: string, ttlSec: number): Promise<boolean> {
  const k = PREFIX + "lock:" + key;
  if (await redisReady()) {
    try {
      const res = await redis.set(k, "1", "EX", ttlSec, "NX");
      return res === "OK";
    } catch {
      /* fall back to memory lock */
    }
  }
  const now = Date.now();
  const existing = mem.get(k);
  if (existing && existing.expiresAt > now) return false;
  mem.set(k, { value: "1", expiresAt: now + ttlSec * 1000 });
  return true;
}

// ---------------------------------------------------------------------------
// Token sessions (the card currently on screen) — keyed by FULL mint, no prefix collisions
// ---------------------------------------------------------------------------

export interface TokenSession {
  token: ResolvedToken;
  report: GatekeeperReport;
}

const TOKEN_TTL_SEC = 30 * 60;

export async function saveTokenSession(s: TokenSession): Promise<void> {
  await kvSet(`tok:${s.token.mint}`, JSON.stringify(s), TOKEN_TTL_SEC);
}

export async function loadTokenSession(mint: string): Promise<TokenSession | null> {
  const raw = await kvGet(`tok:${mint}`);
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as {
      token: Omit<ResolvedToken, "pairCreatedAt"> & { pairCreatedAt: string | null };
      report: Omit<GatekeeperReport, "checkedAt"> & { checkedAt: string };
    };
    return {
      token: {
        ...parsed.token,
        pairCreatedAt: parsed.token.pairCreatedAt ? new Date(parsed.token.pairCreatedAt) : null,
      },
      report: { ...parsed.report, checkedAt: new Date(parsed.report.checkedAt) },
    };
  } catch {
    return null;
  }
}

// ---------------------------------------------------------------------------
// Pending prompts ("reply with a number") — expire so they cannot swallow later messages
// ---------------------------------------------------------------------------

export type PendingPrompt =
  | { kind: "custom_buy"; mint: string }
  | { kind: "dip_buy"; mint: string }
  | { kind: "custom_sell"; positionId: number }
  | { kind: "set_autobuy_sol" }
  | { kind: "set_buy_presets" };

const PROMPT_TTL_SEC = 120;

export async function setPrompt(chatId: string, prompt: PendingPrompt): Promise<void> {
  await kvSet(`prm:${chatId}`, JSON.stringify(prompt), PROMPT_TTL_SEC);
}

export async function takePrompt(chatId: string): Promise<PendingPrompt | null> {
  const raw = await kvGet(`prm:${chatId}`);
  if (!raw) return null;
  await kvDel(`prm:${chatId}`);
  try {
    return JSON.parse(raw) as PendingPrompt;
  } catch {
    return null;
  }
}

export async function clearPrompt(chatId: string): Promise<boolean> {
  return kvDel(`prm:${chatId}`);
}

// ---------------------------------------------------------------------------
// Per-chat rate limiter (sliding window). In-memory is fine: it only needs to blunt floods.
// ---------------------------------------------------------------------------

const hits = new Map<string, number[]>();

/** Returns true if the update is allowed, false if the chat is over its budget. */
export function allowUpdate(chatId: string, max = 15, windowMs = 10_000, now = Date.now()): boolean {
  const arr = (hits.get(chatId) ?? []).filter((t) => now - t < windowMs);
  if (arr.length >= max) {
    hits.set(chatId, arr);
    return false;
  }
  arr.push(now);
  hits.set(chatId, arr);
  return true;
}

/** Test hook: reset limiter + memory KV. */
export function _resetStateForTests(): void {
  hits.clear();
  mem.clear();
}
