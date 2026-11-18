/**
 * Pure formatting helpers for the Telegram UI. No I/O, so they are unit-testable.
 * All user/third-party text (token names, symbols) MUST go through esc() before
 * being placed in an HTML-mode message.
 */

const SUBSCRIPT = ["₀", "₁", "₂", "₃", "₄", "₅", "₆", "₇", "₈", "₉"];

export function esc(input: unknown): string {
  return String(input ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;");
}

function toSubscript(n: number): string {
  return String(n)
    .split("")
    .map((d) => SUBSCRIPT[Number(d)] ?? d)
    .join("");
}

/** Compact USD for market-cap / liquidity / volume style numbers. */
export function fmtUsd(val: number | null | undefined): string {
  if (val === null || val === undefined || !Number.isFinite(val)) return "N/A";
  const abs = Math.abs(val);
  const sign = val < 0 ? "-" : "";
  if (abs >= 1_000_000_000) return `${sign}$${(abs / 1_000_000_000).toFixed(2)}B`;
  if (abs >= 1_000_000) return `${sign}$${(abs / 1_000_000).toFixed(2)}M`;
  if (abs >= 1_000) return `${sign}$${(abs / 1_000).toFixed(1)}k`;
  return `${sign}$${abs.toFixed(0)}`;
}

/**
 * Token price with the "subscript zeros" convention used by Trojan/Photon/BullX:
 * 0.00001234 -> $0.0₄1234. Keeps tiny memecoin prices readable.
 */
export function fmtPrice(p: number | null | undefined): string {
  if (p === null || p === undefined || !Number.isFinite(p) || p <= 0) return "$0";
  if (p >= 1000) return `$${p.toLocaleString("en-US", { maximumFractionDigits: 0 })}`;
  if (p >= 1) return `$${p.toFixed(2)}`;
  if (p >= 0.01) return `$${p.toFixed(4)}`;

  const [mantissa, expStr] = p.toExponential(3).split("e");
  const exp = Number(expStr); // negative
  const zeros = -exp - 1; // leading zeros after the decimal point
  const digits = mantissa.replace(".", "").replace(/0+$/, "") || "0";
  if (zeros >= 4) return `$0.0${toSubscript(zeros)}${digits}`;
  return `$0.${"0".repeat(Math.max(0, zeros))}${digits}`;
}

export function fmtPct(val: number | null | undefined, digits = 1): string {
  if (val === null || val === undefined || !Number.isFinite(val)) return "N/A";
  return `${val >= 0 ? "+" : ""}${val.toFixed(digits)}%`;
}

/** Coloured dot for a signed change. */
export function dot(val: number | null | undefined): string {
  if (val === null || val === undefined || !Number.isFinite(val) || val === 0) return "⚪";
  return val > 0 ? "🟢" : "🔴";
}

export function fmtSol(val: number | null | undefined, digits = 4): string {
  if (val === null || val === undefined || !Number.isFinite(val)) return "N/A";
  const s = val.toFixed(digits).replace(/(\.\d*?)0+$/, "$1").replace(/\.$/, "");
  return s === "-0" ? "0" : s;
}

export function fmtSignedSol(val: number | null | undefined, digits = 4): string {
  if (val === null || val === undefined || !Number.isFinite(val)) return "N/A";
  return `${val >= 0 ? "+" : ""}${fmtSol(val, digits)}`;
}

export function fmtAgeMinutes(mins: number | null | undefined): string {
  if (mins === null || mins === undefined || !Number.isFinite(mins) || mins < 0) return "N/A";
  if (mins < 60) return `${Math.floor(mins)}m`;
  const h = Math.floor(mins / 60);
  if (h < 24) return `${h}h ${Math.floor(mins % 60)}m`;
  const d = Math.floor(h / 24);
  return `${d}d ${h % 24}h`;
}

export function fmtCount(n: number | null | undefined): string {
  if (n === null || n === undefined || !Number.isFinite(n)) return "N/A";
  return n.toLocaleString("en-US");
}

export function shortAddr(addr: string, head = 4, tail = 4): string {
  if (addr.length <= head + tail + 1) return addr;
  return `${addr.slice(0, head)}…${addr.slice(-tail)}`;
}

/** Token amount with sensible precision (1.2M, 34.5k, 1,234.5, 0.0123). */
export function fmtTokens(n: number | null | undefined): string {
  if (n === null || n === undefined || !Number.isFinite(n)) return "N/A";
  const abs = Math.abs(n);
  if (abs >= 1_000_000_000) return `${(n / 1_000_000_000).toFixed(2)}B`;
  if (abs >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`;
  if (abs >= 10_000) return `${(n / 1_000).toFixed(1)}k`;
  if (abs >= 1) return n.toLocaleString("en-US", { maximumFractionDigits: 2 });
  return n.toPrecision(3);
}

/** Text progress bar, e.g. bar(35) -> ▰▰▰▱▱▱▱▱▱▱ */
export function bar(pct: number, width = 10): string {
  const clamped = Math.max(0, Math.min(100, Number.isFinite(pct) ? pct : 0));
  const filled = Math.round((clamped / 100) * width);
  return "▰".repeat(filled) + "▱".repeat(width - filled);
}

export function link(label: string, url: string): string {
  return `<a href="${esc(url).replace(/"/g, "&quot;")}">${esc(label)}</a>`;
}

const TG_HTML_TAGS = new Set(["b", "strong", "i", "em", "u", "ins", "s", "strike", "del", "code", "pre", "a", "tg-spoiler", "blockquote"]);

/**
 * Validates text against Telegram's HTML parse mode rules: only supported tags, properly nested,
 * and every literal < > & escaped. Returns a description of the first problem, or null if valid.
 * Telegram rejects an entire message on a single violation, so we check before sending.
 */
export function findHtmlError(text: string): string | null {
  const badText = (seg: string): string | null => {
    if (/[<>]/.test(seg)) return "unescaped < or >";
    if (/&(?!(amp|lt|gt|quot);|#\d+;)/.test(seg)) return "unescaped &";
    return null;
  };
  const stack: string[] = [];
  const re = /<(\/?)([a-zA-Z-]+)([^<>]*)>/g;
  let last = 0;
  let m: RegExpExecArray | null;
  while ((m = re.exec(text)) !== null) {
    const err = badText(text.slice(last, m.index));
    if (err) return err;
    last = re.lastIndex;
    const name = m[2].toLowerCase();
    if (!TG_HTML_TAGS.has(name)) return `unsupported tag <${name}>`;
    if (m[1]) {
      if (stack.pop() !== name) return `unbalanced </${name}>`;
    } else {
      stack.push(name);
    }
  }
  const tail = badText(text.slice(last));
  if (tail) return tail;
  return stack.length ? `unclosed <${stack[stack.length - 1]}>` : null;
}

/** Best-effort plain-text rendering of our HTML, used when a message fails validation. */
export function htmlToPlain(text: string): string {
  return text
    .replace(/<[^<>]+>/g, "")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&amp;/g, "&");
}

/** Strip Markdown control characters so executor alerts can be re-sent as plain text. */
export function stripMarkdown(text: string): string {
  return text.replace(/[*_`]/g, "");
}
