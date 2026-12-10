/**
 * Zero-dependency PNG mini-chart renderer for Telegram cards.
 * Uses Node's built-in `node:zlib` to encode a 600x240 RGBA PNG buffer showing
 * recorded price trajectory plus optional entry, peak, and stop/invalidation levels.
 */
import { deflateSync } from "node:zlib";

export interface ChartPoint {
  tsMs: number;
  priceUsd: number;
  liquidityUsd?: number;
}

export interface ChartRenderOptions {
  width?: number;
  height?: number;
  entryPriceUsd?: number | null;
  peakPriceUsd?: number | null;
  stopPriceUsd?: number | null;
}

type Rgba = readonly [number, number, number, number];

const BG_COLOR: Rgba = [15, 23, 42, 255]; // #0f172a
const GRID_COLOR: Rgba = [30, 41, 59, 255]; // #1e293b
const BORDER_COLOR: Rgba = [51, 65, 85, 255]; // #334155
const UP_LINE: Rgba = [16, 185, 129, 255]; // #10b981
const UP_FILL: Rgba = [16, 185, 129, 44];
const DOWN_LINE: Rgba = [244, 63, 94, 255]; // #f43f5e
const DOWN_FILL: Rgba = [244, 63, 94, 44];
const ENTRY_COLOR: Rgba = [56, 189, 248, 230]; // #38bdf8
const PEAK_COLOR: Rgba = [245, 158, 11, 220]; // #f59e0b
const STOP_COLOR: Rgba = [239, 68, 68, 235]; // #ef4444

const CRC_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) {
      c = (c & 1) !== 0 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
    }
    table[n] = c >>> 0;
  }
  return table;
})();

function crc32(buf: Buffer): number {
  let c = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    c = CRC_TABLE[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
  }
  return (c ^ 0xffffffff) >>> 0;
}

function pngChunk(type: string, data: Buffer): Buffer {
  const len = Buffer.allocUnsafe(4);
  len.writeUInt32BE(data.length, 0);
  const typeBuf = Buffer.from(type, "ascii");
  const crcBuf = Buffer.allocUnsafe(4);
  crcBuf.writeUInt32BE(crc32(Buffer.concat([typeBuf, data])), 0);
  return Buffer.concat([len, typeBuf, data, crcBuf]);
}

class Canvas {
  readonly width: number;
  readonly height: number;
  readonly pixels: Uint8Array;

  constructor(width: number, height: number, bg: Rgba) {
    this.width = width;
    this.height = height;
    this.pixels = new Uint8Array(width * height * 4);
    for (let i = 0; i < width * height; i++) {
      const o = i * 4;
      this.pixels[o] = bg[0];
      this.pixels[o + 1] = bg[1];
      this.pixels[o + 2] = bg[2];
      this.pixels[o + 3] = bg[3];
    }
  }

  blendPixel(x: number, y: number, color: Rgba): void {
    const ix = Math.round(x);
    const iy = Math.round(y);
    if (ix < 0 || iy < 0 || ix >= this.width || iy >= this.height) return;
    const o = (iy * this.width + ix) * 4;
    const alpha = color[3] / 255;
    if (alpha >= 0.999) {
      this.pixels[o] = color[0];
      this.pixels[o + 1] = color[1];
      this.pixels[o + 2] = color[2];
      this.pixels[o + 3] = 255;
      return;
    }
    const inv = 1 - alpha;
    this.pixels[o] = Math.round(color[0] * alpha + this.pixels[o] * inv);
    this.pixels[o + 1] = Math.round(color[1] * alpha + this.pixels[o + 1] * inv);
    this.pixels[o + 2] = Math.round(color[2] * alpha + this.pixels[o + 2] * inv);
    this.pixels[o + 3] = 255;
  }

  drawLine(x0: number, y0: number, x1: number, y1: number, color: Rgba, thickness = 1, dashed = false): void {
    const dx = x1 - x0;
    const dy = y1 - y0;
    const steps = Math.max(1, Math.ceil(Math.hypot(dx, dy)));
    const half = Math.floor(thickness / 2);
    for (let i = 0; i <= steps; i++) {
      if (dashed && Math.floor(i / 6) % 2 === 1) continue;
      const x = x0 + (dx * i) / steps;
      const y = y0 + (dy * i) / steps;
      for (let ox = -half; ox <= half; ox++) {
        for (let oy = -half; oy <= half; oy++) {
          this.blendPixel(x + ox, y + oy, color);
        }
      }
    }
  }

  fillCircle(cx: number, cy: number, radius: number, color: Rgba): void {
    const r2 = radius * radius;
    for (let dy = -radius; dy <= radius; dy++) {
      for (let dx = -radius; dx <= radius; dx++) {
        if (dx * dx + dy * dy <= r2) {
          this.blendPixel(cx + dx, cy + dy, color);
        }
      }
    }
  }

  toPng(): Buffer {
    const stride = 1 + this.width * 4;
    const raw = Buffer.allocUnsafe(stride * this.height);
    for (let y = 0; y < this.height; y++) {
      const rowStart = y * stride;
      raw[rowStart] = 0; // filter type None
      const srcStart = y * this.width * 4;
      raw.set(this.pixels.subarray(srcStart, srcStart + this.width * 4), rowStart + 1);
    }

    const ihdr = Buffer.allocUnsafe(13);
    ihdr.writeUInt32BE(this.width, 0);
    ihdr.writeUInt32BE(this.height, 4);
    ihdr[8] = 8; // bit depth
    ihdr[9] = 6; // RGBA
    ihdr[10] = 0; // compression
    ihdr[11] = 0; // filter
    ihdr[12] = 0; // interlace

    const signature = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    const idat = deflateSync(raw, { level: 6 });
    return Buffer.concat([
      signature,
      pngChunk("IHDR", ihdr),
      pngChunk("IDAT", idat),
      pngChunk("IEND", Buffer.alloc(0)),
    ]);
  }
}

/**
 * Renders a crisp PNG price chart with optional entry, peak, and stop levels.
 */
export function renderPriceChartPng(points: ChartPoint[], opts: ChartRenderOptions = {}): Buffer {
  const width = Math.max(200, opts.width ?? 600);
  const height = Math.max(120, opts.height ?? 240);
  const padL = 18;
  const padR = 18;
  const padT = 18;
  const padB = 18;
  const plotW = width - padL - padR;
  const plotH = height - padT - padB;

  const canvas = new Canvas(width, height, BG_COLOR);

  // Border & subtle horizontal/vertical grid lines
  canvas.drawLine(padL, padT, width - padR, padT, BORDER_COLOR);
  canvas.drawLine(padL, height - padB, width - padR, height - padB, BORDER_COLOR);
  canvas.drawLine(padL, padT, padL, height - padB, BORDER_COLOR);
  canvas.drawLine(width - padR, padT, width - padR, height - padB, BORDER_COLOR);
  for (let i = 1; i <= 3; i++) {
    const gy = padT + (plotH * i) / 4;
    canvas.drawLine(padL + 1, gy, width - padR - 1, gy, GRID_COLOR);
  }
  for (let i = 1; i <= 4; i++) {
    const gx = padL + (plotW * i) / 5;
    canvas.drawLine(gx, padT + 1, gx, height - padB - 1, GRID_COLOR);
  }

  const clean = points
    .filter((p) => Number.isFinite(p.priceUsd) && p.priceUsd > 0 && Number.isFinite(p.tsMs))
    .sort((a, b) => a.tsMs - b.tsMs);

  if (clean.length === 0) {
    return canvas.toPng();
  }

  const prices = clean.map((p) => p.priceUsd);
  const levels = [opts.entryPriceUsd, opts.peakPriceUsd, opts.stopPriceUsd].filter(
    (v): v is number => typeof v === "number" && Number.isFinite(v) && v > 0
  );
  const allVals = [...prices, ...levels];
  let minP = Math.min(...allVals);
  let maxP = Math.max(...allVals);
  if (maxP <= minP * 1.0001) {
    const mid = (minP + maxP) / 2 || 1;
    minP = mid * 0.95;
    maxP = mid * 1.05;
  } else {
    const margin = (maxP - minP) * 0.08;
    minP = Math.max(0, minP - margin);
    maxP += margin;
  }

  const toY = (p: number): number => {
    const norm = (p - minP) / Math.max(1e-18, maxP - minP);
    return padT + plotH - norm * plotH;
  };

  // Optional horizontal reference levels (drawn behind price curve)
  const drawLevel = (val: number | null | undefined, color: Rgba) => {
    if (typeof val !== "number" || !Number.isFinite(val) || val <= 0) return;
    const y = toY(val);
    canvas.drawLine(padL + 1, y, width - padR - 1, y, color, 1, true);
  };
  drawLevel(opts.peakPriceUsd, PEAK_COLOR);
  drawLevel(opts.entryPriceUsd, ENTRY_COLOR);
  drawLevel(opts.stopPriceUsd, STOP_COLOR);

  const isUp = clean[clean.length - 1].priceUsd >= clean[0].priceUsd;
  const lineColor = isUp ? UP_LINE : DOWN_LINE;
  const fillColor = isUp ? UP_FILL : DOWN_FILL;

  if (clean.length === 1) {
    const y = toY(clean[0].priceUsd);
    canvas.drawLine(padL + 4, y, width - padR - 4, y, lineColor, 2);
    canvas.fillCircle(width - padR - 6, y, 4, lineColor);
    return canvas.toPng();
  }

  const tMin = clean[0].tsMs;
  const tSpan = Math.max(1, clean[clean.length - 1].tsMs - tMin);
  const coords = clean.map((p, idx) => {
    const x =
      clean[clean.length - 1].tsMs === tMin
        ? padL + (plotW * idx) / (clean.length - 1)
        : padL + ((p.tsMs - tMin) / tSpan) * plotW;
    return { x, y: toY(p.priceUsd) };
  });

  // Area fill under the curve
  const baseBottom = height - padB - 1;
  for (let i = 0; i < coords.length - 1; i++) {
    const a = coords[i];
    const b = coords[i + 1];
    const xStart = Math.max(padL + 1, Math.floor(a.x));
    const xEnd = Math.min(width - padR - 1, Math.ceil(b.x));
    for (let x = xStart; x <= xEnd; x++) {
      const t = b.x === a.x ? 0 : Math.max(0, Math.min(1, (x - a.x) / (b.x - a.x)));
      const yTop = Math.ceil(a.y + (b.y - a.y) * t);
      for (let y = yTop; y <= baseBottom; y++) {
        canvas.blendPixel(x, y, fillColor);
      }
    }
  }

  // Price curve + latest marker
  for (let i = 0; i < coords.length - 1; i++) {
    canvas.drawLine(coords[i].x, coords[i].y, coords[i + 1].x, coords[i + 1].y, lineColor, 2);
  }
  const last = coords[coords.length - 1];
  canvas.fillCircle(last.x, last.y, 4, lineColor);

  return canvas.toPng();
}
