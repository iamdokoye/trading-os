/**
 * Pure URL & phishing hygiene checks for third-party token metadata links.
 * Prevents malicious, punycode/homoglyph, IP-literal, credential-bearing,
 * shortened, or drainer-like URLs from rendering as clickable links in Telegram cards.
 */

export interface UrlSafetyResult {
  safe: boolean;
  normalizedUrl: string | null;
  reason: string | null;
}

const URL_SHORTENERS = new Set([
  "bit.ly",
  "tinyurl.com",
  "t.co",
  "goo.gl",
  "ow.ly",
  "is.gd",
  "buff.ly",
  "cutt.ly",
  "rb.gy",
  "shorturl.at",
  "tiny.cc",
  "rebrand.ly",
  "clck.ru",
]);

const OFFICIAL_DOMAINS: Array<{ domain: string; brandTokens: string[] }> = [
  { domain: "x.com", brandTokens: [] },
  { domain: "twitter.com", brandTokens: ["twitter"] },
  { domain: "t.me", brandTokens: ["telegram"] },
  { domain: "telegram.me", brandTokens: ["telegram"] },
  { domain: "discord.gg", brandTokens: ["discord"] },
  { domain: "discord.com", brandTokens: ["discord"] },
  { domain: "dexscreener.com", brandTokens: ["dexscreener"] },
  { domain: "birdeye.so", brandTokens: ["birdeye"] },
  { domain: "rugcheck.xyz", brandTokens: ["rugcheck"] },
  { domain: "solscan.io", brandTokens: ["solscan"] },
  { domain: "jup.ag", brandTokens: ["jupiter", "jup-"] },
  { domain: "raydium.io", brandTokens: ["raydium"] },
  { domain: "meteora.ag", brandTokens: ["meteora"] },
  { domain: "pump.fun", brandTokens: ["pumpfun", "pump-fun"] },
];

const DRAINER_KEYWORDS = [
  "airdrop-claim",
  "claim-airdrop",
  "connect-wallet",
  "wallet-connect",
  "verify-wallet",
  "dapp-sync",
  "sync-wallet",
  "rectify",
  "claim-reward",
  "revoke-now",
];

function isIpLiteral(host: string): boolean {
  if (/^\d{1,3}(\.\d{1,3}){3}$/.test(host)) return true;
  if (host.startsWith("[") && host.endsWith("]")) return true;
  if (/^[0-9a-f:]+$/i.test(host) && host.includes(":")) return true;
  return false;
}

function matchesDomain(host: string, base: string): boolean {
  return host === base || host.endsWith(`.${base}`);
}

/**
 * Validates a third-party URL from DexScreener/token metadata before rendering it
 * as a clickable Telegram hyperlink.
 */
export function inspectMetadataUrl(rawUrl: string): UrlSafetyResult {
  const trimmed = String(rawUrl ?? "").trim();
  if (!trimmed) {
    return { safe: false, normalizedUrl: null, reason: "empty URL" };
  }

  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return { safe: false, normalizedUrl: null, reason: "malformed URL" };
  }

  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    return { safe: false, normalizedUrl: null, reason: `disallowed scheme (${parsed.protocol.replace(":", "")})` };
  }

  if (parsed.username || parsed.password) {
    return { safe: false, normalizedUrl: null, reason: "embedded credentials" };
  }

  const host = parsed.hostname.toLowerCase();
  if (!host || !host.includes(".")) {
    return { safe: false, normalizedUrl: null, reason: "invalid hostname" };
  }

  if (isIpLiteral(host)) {
    return { safe: false, normalizedUrl: null, reason: "IP-literal host" };
  }

  if (host.includes("xn--") || /[^\x00-\x7F]/.test(host)) {
    return { safe: false, normalizedUrl: null, reason: "punycode/IDN host" };
  }

  if (URL_SHORTENERS.has(host)) {
    return { safe: false, normalizedUrl: null, reason: "URL shortener" };
  }

  const fullLower = parsed.href.toLowerCase();
  for (const kw of DRAINER_KEYWORDS) {
    if (fullLower.includes(kw)) {
      return { safe: false, normalizedUrl: null, reason: `suspicious pattern (${kw})` };
    }
  }

  // Flag lookalike brand domains (e.g., dexscreener-airdrop.com, jupiter-claim.ag)
  for (const { domain, brandTokens } of OFFICIAL_DOMAINS) {
    if (matchesDomain(host, domain)) continue;
    for (const token of brandTokens) {
      if (host.includes(token)) {
        return { safe: false, normalizedUrl: null, reason: `lookalike domain (${token})` };
      }
    }
  }

  return { safe: true, normalizedUrl: parsed.href, reason: null };
}
