// Gramática visual dos indicadores. Interpola somente coordenadas do desenho, sem inserir pontos nas séries.
const DASH = [6, 4], DOT = [2, 3];
const PALETTE = {
  dark: { amber: "#F59E0B", violet: "#A78BFA", sky: "#38BDF8", slate: "#94A3B8",
    donchian: "#60A5FA", donchianPast: "#BAAEFF", channelLow: "#38C9D6", channelMid: "#A4B8D9", bollinger: "#91A4FF", keltner: "#39D7CC",
    volume: "#D98CEE", returnLong: "#B3DEA5", neutral: "#E2E8F0", right: "#CBD5E1",
    jaw: "#3B82F6", teeth: "#EF5350", lips: "#22C55E", rise: "#26A69A", fall: "#EF5350",
    positive: "#2DD4BF", negative: "#FB7185", rsiHigh: "#F87171", rsiLow: "#34D399", hot: "#FB923C" },
  light: { amber: "#915200", violet: "#7040B9", sky: "#076A92", slate: "#53657C",
    donchian: "#2763AE", donchianPast: "#6042AD", channelLow: "#087982", channelMid: "#556E90", bollinger: "#4A55B4", keltner: "#087E75",
    volume: "#962775", returnLong: "#34681F", neutral: "#26364A", right: "#44546A",
    jaw: "#2559BD", teeth: "#B72832", lips: "#16723A", rise: "#08786D", fall: "#BA3039",
    positive: "#087C71", negative: "#B63056", rsiHigh: "#C03945", rsiLow: "#087B54", hot: "#BD4E11" },
};

export function visualPalette() {
  return PALETTE[document.documentElement.dataset.theme === "dark" ? "dark" : "light"];
}

// O sinal do ângulo é independente da cauda em que o evento entrou.
export function angularDirection(point) {
  return Number.isFinite(point?.angle) ? Math.sign(point.angle) : 0;
}

export function angularMark(point, palette) {
  const sign = angularDirection(point);
  return sign > 0 ? { sign, label: "Aclive", symbol: "▲", tone: palette.positive }
    : sign < 0 ? { sign, label: "Declive", symbol: "▼", tone: palette.negative }
    : { sign, label: "Sem inclinação", symbol: "●", tone: palette.slate };
}

export function indicatorPane(ind, grouped, shown) {
  if (ind.plot === "overlay") return ["Preço", "right"];
  if (!grouped || ind.plot === "study") return [ind.id, "right"];
  const { id, unit } = ind;
  if (ind.angular_output) return [ind.angular_output === "angle" ? "Ângulos normalizados" : "Desvios angulares", "right"];
  if (unit === "cci_points") return ["CCI", "right"];
  if (unit === "points_0_100") return ["Momentum", "left"];
  if (id.startsWith("momentum.macd_") && unit === "price_units") return ["Momentum", "right"];
  if (unit === "channel_fraction" || id === "trend.efficiency_ratio_20") return ["Posição no canal e eficiência", "right"];
  if (unit === "atr_units") return ["Normalizados por ATR", "right"];
  if (unit === "price_units" && (id.startsWith("channel.") || id === "volatility.atr_14" || id === "trend.alligator_separation")) {
    return ["Amplitude e distância em preço", "right"];
  }
  if (unit === "fraction" && id.startsWith("volatility.")) return ["Compressão e expansão relativas", "right"];
  if (unit === "fraction" && id.startsWith("price.return_")) return ["Retornos", "right"];
  if (id.startsWith("momentum.rsi_") && id.includes("_slope_")) {
    return ["Inclinações", shown.has("momentum.ao_5_34_slope_1") || shown.has("momentum.ac_5_34_5_slope_1") ? "left" : "right"];
  }
  if (unit === "price_units_per_bar") return ["Inclinações", "right"];
  if (/^momentum\.(ao|ac)_/.test(id) && unit === "price_units") return ["AO e AC", "right"];
  if (id.startsWith("momentum.ao_") && unit === "price_units_per_bar_squared") {
    return ["AO e AC", shown.has("momentum.ao_5_34") || shown.has("momentum.ac_5_34_5") ? "left" : "right"];
  }
  if (ind.group === "volume") return ["Volume", id === "volume.real" && shown.has("volume.ticks") ? "left" : "right"];
  return [id, "right"];
}

export function realVolumeStatus(ind) {
  if (ind.id !== "volume.real") return "";
  if (!ind.points.length) return "Volume real sem dados neste recorte.";
  if (ind.points.every(({ value }) => value === 0)) return "Volume real registrou apenas zeros neste recorte.";
  return "";
}

const RULES = {
  "momentum.cci_20": { tone: "sky", zero: true },
  "momentum.rsi_14": { tone: "violet", coloring: "rsi", markers: "rsi", smooth: true },
  "momentum.macd_line_12_26_9": { tone: "neutral", width: 1.6, zero: true },
  "momentum.macd_signal_12_26_9": { tone: "amber", width: 1.2, dash: DASH, zero: true },
  "volatility.atr_14": { tone: "amber", coloring: "heat", fill: 0.08, smooth: true },
  "volatility.atr_pct_14": { tone: "amber", width: 1.4, fill: 0.13 },
  "volatility.bb_20_width": { tone: "bollinger", width: 1.8 },
  "volatility.kc_20_width": { tone: "keltner", width: 1.5, dash: DASH },
  "volatility.bb_20_position": { tone: "bollinger", width: 1.6, markers: "channel" },
  "volatility.kc_20_position": { tone: "keltner", width: 1.4, dash: DASH, markers: "channel" },
  "price.return_1": { tone: "rise", kind: "histogram", coloring: "signed", barWidth: 0.36, zero: true },
  "price.return_5": { tone: "positive", coloring: "zero", width: 1.8, zero: true },
  "price.return_20": { tone: "returnLong", width: 1.4, dash: DASH, zero: true },
  "trend.ema20_distance_atr14": { tone: "positive", coloring: "zero", width: 1.5, zero: true },
  "trend.alligator_separation": { tone: "channelMid", width: 1.4, dash: DASH },
  "trend.efficiency_ratio_20": { tone: "channelMid", width: 1.3, dash: DOT },
  "momentum.ao_5_34_acceleration_1": { tone: "rise", kind: "histogram", coloring: "signed", barWidth: 0.22, barOffset: 0.38, zero: true },
  "volume.real": { tone: "volume", kind: "histogram", barWidth: 0.4 },
  "volume.ticks": { tone: "slate", kind: "histogram", coloring: "candle" },
};
const ALLIGATOR = {
  jaw: { tone: "jaw", width: 1.6, smooth: true },
  teeth: { tone: "teeth", width: 1.4, dash: DASH, smooth: true },
  lips: { tone: "lips", width: 1.8, smooth: true },
};

const DONCHIAN = /^channel\.donchian_20_(current|previous)_(upper|lower|mid|width|position|distance_upper|distance_lower)$/;
const DONCHIAN_LABELS = {
  width: "Largura do canal", position: "Posição no canal",
  distance_upper: "Distância da banda superior", distance_lower: "Distância da banda inferior",
};
const UNITS = {
  degrees: "Graus (°)",
  price_units: "Unid. de preço", channel_fraction: "Fração do canal", fraction: "Fração",
  cci_points: "Pontos CCI", atr_units: "Múltiplos do ATR", points_0_100: "Pontos (0–100)", points_per_3_bars: "Pontos por 3 barras",
  price_units_per_bar: "Unid. de preço por barra", price_units_per_bar_squared: "Unid. de preço por barra²",
  "volume_units:instrument": "Unid. negociadas", ticks: "Ticks",
};

export function indicatorScaleGroups(catalog) {
  const plottable = catalog.filter((ind) => ind.plot);
  const available = new Set(plottable.map(({ id }) => id));
  const groups = new Map();
  const names = { "Amplitude e distância em preço": "Amplitude e distância", "Compressão e expansão relativas": "Larguras relativas" };
  for (const ind of plottable) {
    const [pane, side] = indicatorPane(ind, true, available);
    const bounded = pane === "Posição no canal e eficiência";
    // Painéis de eixo duplo têm dois subconjuntos. O grupo de posição e eficiência usa a mesma referência numérica.
    const key = JSON.stringify([pane, side, bounded ? "reference_0_1" : ind.unit]);
    if (!groups.has(key)) {
      const title = pane === "Momentum" && side === "right" ? "MACD" : names[pane] || pane;
      const unit = bounded ? "Referência 0–1" : UNITS[ind.unit] || ind.unit || "";
      groups.set(key, { title, unit, items: [] });
    }
    groups.get(key).items.push(ind);
  }
  return [...groups.values()].sort((a, b) => Number(b.title === "Preço") - Number(a.title === "Preço"));
}

export function individualCaption(ind) {
  const match = DONCHIAN.exec(ind.id);
  const unit = UNITS[ind.unit] || "";
  if (!match || !DONCHIAN_LABELS[match[2]]) return { title: ind.label, unit, reference: "" };
  const [, reference, output] = match;
  return { title: `Donchian (20) · ${DONCHIAN_LABELS[output]}`, unit,
    reference: reference === "previous" ? "Janela anterior" : "Janela atual" };
}

export function indicatorStyle(ind, order, grouped) {
  const { id } = ind;
  const base = { tone: ["amber", "violet", "sky", "slate"][order % 4], width: 2,
    dash: [[], DASH, DOT][order % 3], kind: "line", opacity: 1 };
  if (ind.angular_output) {
    const slot = ind.angular_source === "momentum.rsi_14" ? 0 : ind.angular_source.startsWith("momentum.") ? 1 : 2;
    const tone = ["violet", "sky", "amber"][slot];
    return { ...base, tone, zero: true,
      ...(ind.angular_output === "angle" ? { angularBand: true, width: 1.7, dash: [[], DASH, DOT][slot] }
        : { kind: "histogram", barWidth: grouped ? 0.22 : 0.56, barOffset: grouped ? (slot - 1) * 0.25 : 0 }) };
  }
  const donchian = DONCHIAN.exec(id);
  const alligator = /^trend\.alligator_(jaw|teeth|lips)_/.exec(id);
  if (donchian) {
    const [, reference, output] = donchian;
    const prior = reference === "previous";
    const solo = !grouped && ind.plot !== "overlay";
    const tone = { width: "sky", lower: "channelLow", mid: "channelMid", distance_upper: "donchian", distance_lower: "channelLow" };
    const markers = output === "position" ? "channel" : prior && output.startsWith("distance_") ? output : null;
    return { ...base, kind: "step", tone: solo && prior ? "donchianPast" : tone[output] || "donchian",
      width: solo ? 1.9 : prior ? 1.35 : output === "mid" ? 1 : output === "position" ? 1.4 : 1.6,
      dash: prior ? DASH : output === "mid" ? DOT : [],
      opacity: prior && !solo ? 0.56 : 1, markers, zero: output.startsWith("distance_") };
  }
  if (alligator) return { ...base, dash: [], ...ALLIGATOR[alligator[1]] };
  if (RULES[id]) return { ...base, dash: [], ...RULES[id] };
  if (/^momentum\.rsi_\d+_slope_\d+$/.test(id)) return { ...base, tone: "positive", width: 1.8, dash: [], coloring: "zero", fill: 0.18, zero: true };
  if (id.includes("macd_histogram") || /^momentum\.ao_\d+_\d+$/.test(id) || (!grouped && /^momentum\.ac_\d+_\d+_\d+$/.test(id))) {
    return { ...base, kind: "histogram", tone: "rise", coloring: "impulse", zero: true };
  }
  if (/^momentum\.(ao|ac)_/.test(id)) {
    return { ...base, tone: "positive", width: 1.5, dash: id.startsWith("momentum.ac_") ? DASH : [], coloring: "zero", zero: true };
  }
  return base;
}

export function candleDirection(bar) {
  if (!Number.isFinite(bar?.open) || !Number.isFinite(bar?.close)) return 0;
  return Math.sign(bar.close - bar.open);
}

export function indicatorVisualNote(id) {
  if (id.startsWith("angular.")) return "Inclinação em 3 barras, referências das 100 barras anteriores. A marca registra a entrada além do percentil 5 ou 95.";
  if (id === "volume.ticks") return "A barra fica verde no candle de alta, vermelha no de baixa e cinza quando abertura e fechamento coincidem.";
  if (id === "momentum.rsi_14") return "O ponto marca a entrada abaixo de 30 ou acima de 70.";
  if (id.endsWith("_position")) return "O ponto marca a entrada fora da faixa de 0 a 1.";
  if (id.includes("donchian_20_previous_distance_")) return "O ponto marca a primeira passagem pelo limite da janela anterior.";
  if (id === "momentum.ao_5_34_acceleration_1") return "As barras estreitas representam a segunda diferença do AO.";
  return "";
}

export function lastValueColor(style, value, palette, direction = 0) {
  if (style.coloring === "candle") return palette[direction > 0 ? "rsiLow" : direction < 0 ? "rsiHigh" : "slate"];
  if (style.coloring === "rsi" && value > 70) return palette.rsiHigh;
  if (style.coloring === "rsi" && value < 30) return palette.rsiLow;
  if (style.coloring === "impulse" || style.coloring === "signed") return palette[value < 0 ? "fall" : "rise"];
  if (style.coloring === "zero") return palette[value < 0 ? "negative" : "positive"];
  return palette[style.tone];
}

// Trecho dividido exatamente em coordenadas de exibição, sem fabricar amostra ou timestamp.
export function thresholdSegments(a, b, thresholds) {
  const cut = [0, 1];
  for (const level of thresholds) {
    const t = (level - a.value) / (b.value - a.value);
    if (t > 0 && t < 1) cut.push(t);
  }
  cut.sort((x, y) => x - y);
  const at = (t) => ({ x: a.x + (b.x - a.x) * t, y: a.y + (b.y - a.y) * t,
    value: a.value + (b.value - a.value) * t });
  return cut.slice(1).map((end, i) => [at(cut[i]), at(end)]);
}

export function strokeSample(ctx, style, palette, x, y, width) {
  const color = palette[style.tone];
  ctx.save();
  ctx.lineWidth = style.width;
  ctx.globalAlpha = style.opacity;
  ctx.strokeStyle = ctx.fillStyle = color;
  if (style.kind === "histogram") {
    if (style.coloring === "candle") ctx.fillStyle = palette.rsiLow;
    ctx.fillRect(x + 1, y - 4, 3, 4);
    ctx.fillStyle = style.coloring === "candle" ? palette.rsiHigh
      : style.coloring === "impulse" || style.coloring === "signed" ? palette.fall : color;
    ctx.fillRect(x + 6, y, 3, 4);
    ctx.fillStyle = color;
    ctx.fillRect(x + 11, y - 3, 3, 3);
  } else {
    if (style.fill) { ctx.globalAlpha *= style.fill * 3; ctx.fillRect(x, y, width, 4); ctx.globalAlpha = style.opacity; }
    ctx.setLineDash(style.dash.map((length) => length * 0.55));
    ctx.beginPath();
    ctx.moveTo(x, style.kind === "step" ? y + 2 : y);
    if (style.kind === "step") { ctx.lineTo(x + width / 2, y + 2); ctx.lineTo(x + width / 2, y - 2); }
    ctx.lineTo(x + width, style.kind === "step" ? y - 2 : y);
    ctx.stroke();
  }
  ctx.restore();
}

function contiguous(points, visit) {
  for (let i = 1; i < points.length; i++) {
    const a = points[i - 1], b = points[i];
    if (a.index + 1 === b.index) visit(a, b, i);
  }
}

// Média de referência das 20 barras válidas anteriores à observação. Uma lacuna reinicia a janela.
function prepare(item, indices, directions) {
  const points = [];
  let total = 0, start = 0;
  for (const point of item.ind.points) {
    const index = indices.get(point.time);
    if (index === undefined) continue;
    const last = points.at(-1);
    if (!last || last.index + 1 !== index) { start = points.length; total = 0; }
    const sample = { ...point, index };
    if (item.style.coloring === "candle") sample.direction = item.ind.neutralCandle ? 0 : directions[index];
    if (item.style.coloring === "heat") {
      if (points.length - start === 20) {
        sample.hot = point.value > total / 20;
        total -= points[start++].value;
      }
      total += point.value;
    }
    sample.prior = last?.index + 1 === index ? last.value : null;
    points.push(sample);
  }
  return { ...item, points };
}

function lowerBound(points, index) {
  let low = 0, high = points.length;
  while (low < high) {
    const mid = (low + high) >> 1;
    if (points[mid].index < index) low = mid + 1;
    else high = mid;
  }
  return low;
}

function toPixels(item, scale, range) {
  const { points, study } = item;
  const start = lowerBound(points, Math.floor(range.from) - 1);
  const end = lowerBound(points, Math.ceil(range.to) + 2);
  const pixels = [];
  for (let i = start; i < end; i++) {
    // O índice vem da lista de barras. Os indicadores usam um subconjunto desse mesmo eixo.
    const point = points[i], x = scale.logicalToCoordinate(point.index), y = study.series.priceToCoordinate(point.value);
    if (x !== null && y !== null) pixels.push({ ...point, x, y });
  }
  return pixels;
}

function baseline(ctx, y, width, tone, dash = DASH) {
  if (y === null) return;
  ctx.strokeStyle = tone;
  ctx.lineWidth = 1;
  ctx.setLineDash(dash);
  ctx.beginPath(); ctx.moveTo(0, y); ctx.lineTo(width, y); ctx.stroke();
}

function band(ctx, upper, lower, { step = false, below = false } = {}) {
  const matching = new Map(lower.map((p) => [p.index, p]));
  ctx.beginPath();
  contiguous(upper, (a, b) => {
    let c = matching.get(a.index), d = matching.get(b.index);
    if (!c || !d) return;
    let x1 = a.x, x2 = b.x, y1 = a.y, y2 = step ? a.y : b.y;
    let bottom1 = c.y, bottom2 = step ? c.y : d.y;
    if (below) {
      const l = a.value - c.value, r = b.value - d.value;
      if (l >= 0 && r >= 0) return;
      if ((l < 0) !== (r < 0)) {
        const t = l / (l - r), x = a.x + (b.x - a.x) * t, y = a.y + (b.y - a.y) * t;
        if (l < 0) { x2 = x; y2 = bottom2 = y; }
        else { x1 = x; y1 = bottom1 = y; }
      }
    }
    ctx.moveTo(x1, y1);
    ctx.lineTo(x2, y2);
    ctx.lineTo(x2, bottom2);
    ctx.lineTo(x1, bottom1);
    ctx.closePath();
  });
  ctx.fill();
}

function paintThresholdBands(ctx, size, item, levels, tones) {
  const ys = levels.map((value) => item.study.series.priceToCoordinate(value));
  if (ys.some((y) => y === null)) return;
  ctx.globalAlpha = 0.065;
  for (const [i, from, to] of [[0, ys[0], ys[1]], [1, ys[3], ys[4]]]) {
    ctx.fillStyle = tones[i];
    ctx.fillRect(0, Math.min(from, to), size.width, Math.abs(from - to));
  }
  ctx.globalAlpha = 0.31;
  for (const y of ys.slice(1, 4)) baseline(ctx, y, size.width, tones[2]);
}

function paintAngularBand(ctx, { pixels, study, style }, palette) {
  const references = (field) => pixels.flatMap((point) => {
    const value = point.angular?.[field];
    if (!Number.isFinite(value)) return [];
    const y = study.series.priceToCoordinate(value);
    return y === null ? [] : [{ ...point, y, value }];
  });
  ctx.globalAlpha = 0.12;
  ctx.fillStyle = palette[style.tone];
  band(ctx, references("upper"), references("lower"));
  ctx.globalAlpha = 0.8;
  ctx.beginPath();
  ctx.strokeStyle = palette[style.tone];
  ctx.setLineDash(DOT);
  contiguous(references("mean"), (a, b) => { ctx.moveTo(a.x, a.y); ctx.lineTo(b.x, b.y); });
  ctx.stroke();
  ctx.setLineDash([]);
}

function paintAngularEvents(ctx, item, palette, opacity, spacing, shared) {
  const offset = shared ? (item.style.barOffset || 0) * spacing : 0;
  ctx.globalAlpha = opacity;
  for (const point of item.pixels) {
    if (point.angular?.event !== 1 && point.angular?.event !== -1) continue;
    const { sign, tone } = angularMark(point.angular, palette);
    const x = point.x + offset, y = point.y;
    ctx.fillStyle = tone;
    ctx.strokeStyle = palette.neutral;
    ctx.lineWidth = 1;
    ctx.beginPath();
    if (sign) {
      ctx.moveTo(x, y - 4.5 * sign);
      ctx.lineTo(x - 3.5, y + 2.5 * sign);
      ctx.lineTo(x + 3.5, y + 2.5 * sign);
      ctx.closePath();
    } else ctx.arc(x, y, 3, 0, 2 * Math.PI);
    ctx.fill();
    ctx.stroke();
  }
}

function paintContext(ctx, size, rendered, palette, opacity) {
  const get = (id) => [...rendered.values()].find(({ ind }) => ind.id === id);
  const cci = get("momentum.cci_20");
  if (cci) {
    ctx.globalAlpha = 0.58;
    for (const level of [-100, 100]) baseline(ctx, cci.study.series.priceToCoordinate(level), size.width, palette.sky, DOT);
  }
  const rsi = get("momentum.rsi_14");
  const position = [...rendered.values()].find((item) => item.ind.unit === "channel_fraction") || get("trend.efficiency_ratio_20");
  if (rsi) paintThresholdBands(ctx, size, rsi, [0, 30, 50, 70, 100], [palette.rsiLow, palette.rsiHigh, palette.violet]);
  if (position) {
    paintThresholdBands(ctx, size, position, [0, 0.2, 0.5, 0.8, 1], [palette.bollinger, palette.keltner, palette.slate]);
  }
  const zeroAxes = new Set();
  for (const item of rendered.values()) {
    if (!item.style.zero || zeroAxes.has(item.axis)) continue;
    zeroAxes.add(item.axis);
    ctx.globalAlpha = item.axis === "right" ? 0.63 : 0.50;
    baseline(ctx, item.study.series.priceToCoordinate(0), size.width, palette.neutral, DOT);
  }

  const contexts = new Map();
  for (const item of rendered.values()) {
    const key = item.ind.comparisonContext ?? "";
    if (!contexts.has(key)) contexts.set(key, new Map());
    contexts.get(key).set(item.ind.id, item);
  }
  for (const context of contexts.values()) paintRelatedBands(ctx, size, context, palette, opacity);
}

function paintRelatedBands(ctx, size, context, palette, opacity) {
  const get = (id) => context.get(id);
  const upper = get("channel.donchian_20_current_upper"), lower = get("channel.donchian_20_current_lower");
  const bb = get("volatility.bb_20_width"), kc = get("volatility.kc_20_width");
  if (upper && lower) {
    ctx.globalAlpha = 0.07 * Math.min(opacity(upper), opacity(lower));
    ctx.fillStyle = palette.donchian;
    band(ctx, upper.pixels, lower.pixels, { step: true });
  }
  if (bb && kc) {
    ctx.globalAlpha = 0.12 * Math.min(opacity(bb), opacity(kc));
    ctx.fillStyle = palette.amber;
    band(ctx, bb.pixels, kc.pixels, { below: true });
  }

  const jaw = get("trend.alligator_jaw_13"), teeth = get("trend.alligator_teeth_8"), lips = get("trend.alligator_lips_5");
  if (jaw && teeth && lips) {
    const j = new Map(jaw.pixels.map((p) => [p.index, p.value]));
    const t = new Map(teeth.pixels.map((p) => [p.index, p.value]));
    ctx.globalAlpha = 0.04 * Math.min(opacity(jaw), opacity(teeth), opacity(lips));
    for (const up of [true, false]) {
      ctx.fillStyle = up ? palette.rise : palette.fall;
      ctx.beginPath();
      contiguous(lips.pixels, (a, b) => {
        const tooth = t.get(a.index), base = j.get(a.index);
        if (up ? a.value > tooth && tooth > base : a.value < tooth && tooth < base) ctx.rect(a.x, 0, b.x - a.x, size.height);
      });
      ctx.fill();
    }
  }
}

function paintFill(ctx, item, palette, opacity) {
  const { style, pixels, study } = item;
  if (!style.fill) return;
  const zero = study.series.priceToCoordinate(0);
  if (zero === null) return;
  const slope = style.coloring === "zero";
  for (const sign of slope ? [1, -1] : [1]) {
    ctx.globalAlpha = opacity * style.fill;
    ctx.fillStyle = palette[slope ? (sign > 0 ? "positive" : "negative") : style.tone];
    ctx.beginPath();
    contiguous(pixels, (a, b) => {
      const parts = slope ? thresholdSegments(a, b, [0]) : [[a, b]];
      for (const [left, right] of parts) {
        if (slope && sign * (left.value + right.value) <= 0) continue;
        ctx.moveTo(left.x, zero);
        ctx.lineTo(left.x, left.y);
        ctx.lineTo(right.x, right.y);
        ctx.lineTo(right.x, zero);
        ctx.closePath();
      }
    });
    ctx.fill();
  }
}

function paintHistogram(ctx, item, palette, opacity, spacing, volumePair, sharedPane) {
  const { style, pixels, study } = item;
  const zero = study.series.priceToCoordinate(0);
  if (zero === null) return;
  const paired = volumePair && item.ind.group === "volume";
  const width = (paired ? 0.34 : style.barWidth || 0.6) * spacing;
  const offset = (paired ? (item.axis === "left" ? -0.18 : 0.18) : sharedPane ? style.barOffset || 0 : 0) * spacing;
  for (const p of pixels) {
    const signed = style.coloring === "impulse";
    const positive = p.value > 0;
    const accelerating = p.prior !== null && (positive ? p.value > p.prior : p.value < p.prior);
    ctx.globalAlpha = opacity * (!signed || accelerating ? 1 : 0.4);
    ctx.fillStyle = lastValueColor(style, p.value, palette, p.direction);
    ctx.fillRect(p.x + offset - width / 2, Math.min(p.y, zero), width, Math.abs(zero - p.y));
  }
}

function paintEntries(ctx, markers, pixels, palette, tone) {
  const levels = { rsi: [30, 70], channel: [0, 1], distance_upper: [null, 0], distance_lower: [0, null] };
  const [lower, upper] = levels[markers];
  for (const [limit, entered, color] of [
    [lower, (before, now, edge) => before >= edge && now < edge, markers === "rsi" ? "rsiLow" : tone],
    [upper, (before, now, edge) => before <= edge && now > edge, markers === "rsi" ? "rsiHigh" : tone],
  ]) {
    if (limit === null) continue;
    ctx.fillStyle = palette[color];
    ctx.beginPath();
    for (const p of pixels) if (p.prior !== null && entered(p.prior, p.value, limit)) {
      ctx.moveTo(p.x + 2, p.y);
      ctx.arc(p.x, p.y, 2, 0, Math.PI * 2);
    }
    ctx.fill();
  }
}

function paintLine(ctx, item, palette, opacity) {
  const { style, pixels } = item;
  const levels = style.coloring === "zero" ? [0] : style.coloring === "rsi" ? [30, 70] : [];
  ctx.globalAlpha = opacity;
  ctx.lineWidth = style.width;
  ctx.lineJoin = ctx.lineCap = "round";
  ctx.setLineDash(style.dash);
  let last = null, tone = "";
  const lineTo = (a, b, nextTone, before, after) => {
    if (nextTone !== tone) {
      if (last) ctx.stroke();
      ctx.beginPath();
      ctx.strokeStyle = palette[nextTone];
      tone = nextTone;
      last = null;
    }
    if (!last || last.x !== a.x || last.y !== a.y) ctx.moveTo(a.x, a.y);
    if (style.kind === "step") ctx.lineTo(b.x, a.y);
    if (style.smooth && before && after) {
      // Limita os controles ao intervalo do segmento para manter a forma sem ultrapassar os valores.
      const limit = (y) => Math.min(Math.max(a.y, b.y), Math.max(Math.min(a.y, b.y), y));
      const dx = (b.x - a.x) / 3;
      ctx.bezierCurveTo(a.x + dx, limit(a.y + (b.y - before.y) / 6),
        b.x - dx, limit(b.y - (after.y - a.y) / 6), b.x, b.y);
    } else ctx.lineTo(b.x, b.y);
    last = b;
  };
  contiguous(pixels, (a, b, i) => {
    const parts = levels.length ? thresholdSegments(a, b, levels) : [[a, b]];
    for (const [left, right] of parts) {
      const middle = (left.value + right.value) / 2;
      let color = style.tone;
      if (style.coloring === "zero") color = middle < 0 ? "negative" : "positive";
      if (style.coloring === "rsi") color = middle > 70 ? "rsiHigh" : middle < 30 ? "rsiLow" : style.tone;
      if (a.hot) color = "hot";
      const before = parts.length === 1 && a.index - 1 === pixels[i - 2]?.index ? pixels[i - 2] : null;
      const after = parts.length === 1 && b.index + 1 === pixels[i + 1]?.index ? pixels[i + 1] : null;
      lineTo(left, right, color, before, after);
    }
  });
  if (last) ctx.stroke();
  for (let i = 0; i < pixels.length; i++) {
    const p = pixels[i];
    if (pixels[i - 1]?.index === p.index - 1 || pixels[i + 1]?.index === p.index + 1) continue;
    ctx.fillStyle = palette[style.tone];
    ctx.beginPath(); ctx.arc(p.x, p.y, style.width, 0, Math.PI * 2); ctx.fill();
  }
  if (style.markers) paintEntries(ctx, style.markers, pixels, palette, style.tone);
}

export function axisRange(ind, style, original) {
  const info = original();
  if (!info?.priceRange) return info;
  const { minValue, maxValue } = info.priceRange;
  if (style.angularBand) return { ...info, priceRange: { minValue: -90, maxValue: 90 } };
  if (ind.unit === "cci_points") {
    return { ...info, priceRange: { minValue: Math.min(minValue, -100), maxValue: Math.max(maxValue, 100) } };
  }
  if (ind.unit === "points_0_100") return { ...info, priceRange: { minValue: 0, maxValue: 100 } };
  if (ind.unit === "channel_fraction" || ind.id === "trend.efficiency_ratio_20") {
    return { ...info, priceRange: { minValue: Math.min(minValue, 0), maxValue: Math.max(maxValue, 1) } };
  }
  if (style.fill || style.zero || style.kind === "histogram") {
    return { ...info, priceRange: { minValue: Math.min(minValue, 0), maxValue: Math.max(maxValue, 0) } };
  }
  return info;
}

export function createPaneArt(chart, pane) {
  const scale = chart.timeScale();
  let entries = [], focused = null, redraw = () => {}, screen = null;
  const opacity = (item) => !focused ? item.style.opacity : (item.instance ?? item.ind.id) === focused ? 1 : 0.15 * item.style.opacity;
  function projected() {
    if (screen) return screen;
    const range = scale.getVisibleLogicalRange();
    if (!range) return null;
    screen = new Map(entries.map((item) => [item.instance ?? item.ind.id, { ...item, pixels: toPixels(item, scale, range) }]));
    return screen;
  }
  const view = (depth, draw) => ({ zOrder: () => depth, renderer: () => ({
    draw(target) {
      const rendered = projected();
      if (!rendered?.size) return;
      target.useMediaCoordinateSpace(({ context, mediaSize }) => {
        const palette = visualPalette();
        context.save();
        draw(context, mediaSize, rendered, palette);
        context.restore();
      });
    },
  }) });
  const views = [
    view("bottom", (ctx, size, rendered, palette) => {
      paintContext(ctx, size, rendered, palette, opacity);
      const angular = [...rendered.values()].filter((item) => item.style.angularBand);
      const reference = angular.find((item) => (item.instance ?? item.ind.id) === focused) || angular[0];
      if (reference) paintAngularBand(ctx, reference, palette);
      for (const item of rendered.values()) paintFill(ctx, item, palette, opacity(item));
    }),
    view("normal", (ctx, size, rendered, palette) => {
      const spacing = Math.abs(scale.logicalToCoordinate(1) - scale.logicalToCoordinate(0));
      const volumes = new Set([...rendered.values()].map(({ ind }) => ind.id));
      const volumePair = volumes.has("volume.real") && volumes.has("volume.ticks");
      const ordered = [...rendered.values()].sort((a, b) => {
        const order = (item) => (item.instance ?? item.ind.id) === focused ? 3 : item.style.kind === "histogram" ? 0 : item.style.opacity < 1 ? 1 : 2;
        return order(a) - order(b);
      });
      for (const item of ordered) {
        if (item.style.kind === "histogram") paintHistogram(ctx, item, palette, opacity(item), spacing, volumePair, rendered.size > 1);
        else paintLine(ctx, item, palette, opacity(item));
        if (item.ind.angular_output) paintAngularEvents(ctx, item, palette, opacity(item), spacing, rendered.size > 1);
      }
      screen = null;
    }),
  ];
  const primitive = {
    attached({ requestUpdate }) { redraw = requestUpdate; },
    updateAllViews() { screen = null; },
    paneViews: () => views,
  };
  pane.attachPrimitive(primitive);
  return {
    set(items, indices, directions = []) {
      entries = items.map((item) => prepare(item, indices, directions));
      screen = null;
      redraw();
    },
    focus(id) { if (focused !== id) { focused = id; redraw(); } },
    remove() { pane.detachPrimitive(primitive); },
  };
}
