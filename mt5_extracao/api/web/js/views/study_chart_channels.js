// Adapt only the presentation of frozen channels. The report and its UTC grid are never modified.
export function studyChartChannels(report, times, catalog) {
  const several = report.populations.length > 1;
  const occurrences = new Map();
  return report.channels.map((channel, index) => {
    const { feature, id: key, name, timeframe, unit } = channel;
    const pulse = Boolean(channel.linked_source);
    const registered = !pulse && key === `${timeframe}:${feature}` && catalog.get(feature)?.plot
      ? catalog.get(feature) : null;
    const id = registered?.id ?? key;
    const order = occurrences.get(id) || 0;
    occurrences.set(id, order + 1);
    const label = several ? `${name} · ${timeframe}` : name;
    const neutralCandle = id === "volume.ticks" && timeframe !== report.grid_timeframe;
    const style = {};
    if (channel.rule === "candidate") Object.assign(style, { kind: "step", zero: true });
    if (order) Object.assign(style, { dash: order % 2 ? [6, 4] : [2, 3], width: 1 + order % 3 });
    const points = [];
    channel.values.forEach((value, index) => {
      if (Number.isFinite(value)) points.push({ time: times[index], value, ...(channel.angular ? { angular: channel.angular[index] } : {}) });
    });
    return { ...registered, id, key, label, unit, plot: registered?.plot || "study", comparisonContext: timeframe,
      pulse, style, neutralCandle, points, order: index,
      note: neutralCandle ? "Cor neutra: o volume pertence a outro timeframe." : undefined };
  });
}
