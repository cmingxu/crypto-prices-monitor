import { useEffect, useMemo, useRef, useState } from "react";
import ReactECharts from "echarts-for-react";
import type { EChartsOption } from "echarts";
import { useCryptoData } from "../hooks/useCryptoData";
import type { IntervalRow } from "../types";

const WINDOW_MS = 30_000;
const HISTORY_MS = 30_000;
const windowPct = (WINDOW_MS / HISTORY_MS) * 100;

function pad2(n: number) {
  return n < 10 ? `0${n}` : `${n}`;
}
function pad3(n: number) {
  if (n < 10) return `00${n}`;
  if (n < 100) return `0${n}`;
  return `${n}`;
}
function formatTime(tsMs: number) {
  const d = new Date(tsMs);
  return `${pad2(d.getMinutes())}:${pad2(d.getSeconds())}.${pad3(d.getMilliseconds())}`;
}

function formatPrice(n: number) {
  if (!Number.isFinite(n) || n <= 0) return "—";
  return new Intl.NumberFormat(undefined, {
    maximumFractionDigits: 2,
    minimumFractionDigits: 2,
  }).format(n);
}

export default function ChartPage() {
  const { connected, header, rows } = useCryptoData();
  const [history, setHistory] = useState<IntervalRow[]>([]);
  const [paused, setPaused] = useState(false);
  const [showInfo, setShowInfo] = useState(false);
  const pausedRef = useRef(false);
  const chartRef = useRef<ReactECharts | null>(null);
  const [dzStart, setDzStart] = useState(100 - windowPct);
  const [dzEnd, setDzEnd] = useState(100);
  const userScrolledRef = useRef(false);

  useEffect(() => {
    pausedRef.current = paused;
  }, [paused]);

  // Auto-scroll to latest data when unpaused
  useEffect(() => {
    if (paused) return;
    userScrolledRef.current = false;
    setDzStart(100 - windowPct);
    setDzEnd(100);
  }, [paused, history.length]);

  // Accumulate rows into a rolling window
  useEffect(() => {
    if (paused) return;
    setHistory((prev) => {
      const now = Date.now();
      const cutoff = now - HISTORY_MS;

      if (rows.length > 0) {
        const latestRow = rows[0];
        if (prev.length === 0 || latestRow.tsMs > prev[0].tsMs + 1000) {
          return rows.filter((r) => r.tsMs >= cutoff).slice(0, 6000);
        }
      }

      const existingTs = new Set(prev.map((r) => r.tsMs));
      const newRows = rows.filter((r) => !existingTs.has(r.tsMs) && r.tsMs >= cutoff);

      if (newRows.length === 0) {
        const pruned = prev.filter((r) => r.tsMs >= cutoff);
        if (pruned.length !== prev.length) return pruned;
        return prev;
      }

      const merged = [...newRows, ...prev]
        .sort((a, b) => b.tsMs - a.tsMs)
        .filter((r) => r.tsMs >= cutoff)
        .slice(0, 6000);

      return merged;
    });
  }, [rows, paused]);

  // Space key toggles pause
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.code === "Space") {
        e.preventDefault();
        setPaused((p) => !p);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const option: EChartsOption = useMemo(() => {
    if (history.length === 0) {
      return {
        title: { text: "Waiting for data...", left: "center", top: "center" },
      };
    }

    const dataPoints = history.sort((a, b) => a.tsMs - b.tsMs);

    const maxPoints = 900;
    let sampled = dataPoints;
    if (dataPoints.length > maxPoints) {
      const step = Math.floor(dataPoints.length / maxPoints);
      sampled = dataPoints.filter((_, i) => i % step === 0);
    }

    const clampPrice = (p: number) => (p > 70000 && p < 90000 ? p : null);

    const times = sampled.map((r) => formatTime(r.tsMs));
    const bncPrices = sampled.map((r) => clampPrice(r.avgPrice));
    const wavgPrices = sampled.map((r) => (r.wavgPrice ? clampPrice(r.wavgPrice) : null));
    const tradeCounts = sampled.map((r, i) => {
      let sum = 0;
      for (let j = Math.max(0, i - 6); j <= i; j++) sum += sampled[j].tradeCount;
      return sum;
    });
    const tradeSizes = sampled.map((r, i) => {
      let sum = 0;
      for (let j = Math.max(0, i - 6); j <= i; j++) sum += sampled[j].totalSize;
      return sum;
    });
    const polymarketAs = sampled.map((r) => (r.polymarketA != null ? r.polymarketA : null));
    const polymarketBs = sampled.map((r) => (r.polymarketB != null ? r.polymarketB : null));
    const exchangeCounts = sampled.map((r, i) => {
      const seen = new Set<string>();
      for (let j = Math.max(0, i - 6); j <= i; j++) {
        for (const [name, v] of Object.entries(sampled[j].venues)) {
          if ((v.spotCount ?? 0) > 0) seen.add(`${name}_Spot`);
          if ((v.futureCount ?? 0) > 0) seen.add(`${name}_Future`);
        }
      }
      return seen.size;
    });
    const maxExchanges = Math.max(1, ...exchangeCounts);
    const makeScatter = (minCount: number) =>
      sampled.map((r, i) => {
        const v = exchangeCounts[i];
        if (v < minCount) return null;
        const t = v / maxExchanges;
        const r_ = Math.round(252 + t * (127 - 252));
        const g = Math.round(165 + t * (29 - 165));
        const b = Math.round(165 + t * (29 - 165));
        const y = sampled[i].tradeCount;
        return { value: y, exchangeCount: v, itemStyle: { color: `rgb(${r_},${g},${b})` } };
      });
    const scatterAll = makeScatter(1);   // chart1: all trade counts > 0
    const scatterGt2 = makeScatter(3);   // chart2: only trade counts > 2

    // bubble: acc trade size * unique exchange count (both ~70ms rolling)
    const bubbleData = sampled.map((r, i) => {
      const sz = tradeSizes[i] * exchangeCounts[i];
      return sz > 0 ? sz : null;
    });
    const maxBubble = Math.max(1, ...bubbleData.filter((v): v is number => v != null));

    // Burst/5s: count contiguous bursts where rolling unique exchanges >= 3 (same as Ex(all) logic)
    // Also compute rolling counts for background highlighting
    const rollingExCounts: number[] = [];
    const burstIntervals5s = sampled.map((_, i) => {
      const windowStart = Math.max(0, i - 500);
      // Compute rolling unique exchange count (7-bucket window) for each position
      const rollingCounts: number[] = [];
      for (let j = windowStart; j <= i; j++) {
        const seen = new Set<string>();
        const lookback = Math.max(0, j - 6);
        for (let k = lookback; k <= j; k++) {
          const r = sampled[k];
          for (const [name, v] of Object.entries(r.venues)) {
            if ((v.spotCount ?? 0) > 0) seen.add(`${name}_Spot`);
            if ((v.futureCount ?? 0) > 0) seen.add(`${name}_Future`);
          }
        }
        rollingCounts.push(seen.size);
      }
      // Store the rolling count at this point (for background regions)
      if (i === 0) {
        // first pass: compute rolling counts for the full visible range
      }
      // Detect contiguous bursts (rolling count >= 3 = burst)
      let bursts = 0;
      let inBurst = false;
      for (const cnt of rollingCounts) {
        if (cnt >= 3 && !inBurst) {
          bursts++;
          inBurst = true;
        } else if (cnt < 3) {
          inBurst = false;
        }
      }
      return bursts;
    });

    // Compute rolling exchange count at each point (7-bucket window) for background regions
    for (let i = 0; i < sampled.length; i++) {
      const seen = new Set<string>();
      const lookback = Math.max(0, i - 6);
      for (let k = lookback; k <= i; k++) {
        const r = sampled[k];
        for (const [name, v] of Object.entries(r.venues)) {
          if ((v.spotCount ?? 0) > 0) seen.add(`${name}_Spot`);
          if ((v.futureCount ?? 0) > 0) seen.add(`${name}_Future`);
        }
      }
      rollingExCounts.push(seen.size);
    }

    // Find contiguous burst regions for background highlighting
    const burstColors = [
      "rgba(251, 191, 36, 0.12)",
      "rgba(52, 211, 153, 0.12)",
      "rgba(96, 165, 250, 0.12)",
      "rgba(244, 114, 182, 0.12)",
      "rgba(167, 139, 250, 0.12)",
    ];
    const burstRegions: Array<{ start: number; end: number; color: string }> = [];
    let regionStart = -1;
    let colorIdx = 0;
    for (let i = 0; i < rollingExCounts.length; i++) {
      if (rollingExCounts[i] >= 3 && regionStart < 0) {
        regionStart = i;
      } else if (rollingExCounts[i] < 3 && regionStart >= 0) {
        burstRegions.push({
          start: regionStart,
          end: i - 1,
          color: burstColors[colorIdx % burstColors.length],
        });
        colorIdx++;
        regionStart = -1;
      }
    }
    if (regionStart >= 0) {
      burstRegions.push({
        start: regionStart,
        end: rollingExCounts.length - 1,
        color: burstColors[colorIdx % burstColors.length],
      });
    }

    const labelInterval = Math.max(1, Math.floor(times.length / 8) - 1);

    return {
      animation: false,
      animationDuration: 0,
      animationDurationUpdate: 0,
      tooltip: {
        trigger: "axis",
        axisPointer: { type: "cross" },
        formatter: (params: any) => {
          if (!Array.isArray(params)) return "";
          const allParams = params.flat();
          let html = `<div class="font-mono text-xs">${allParams[0]?.axisValue ?? ""}</div>`;
          for (const p of allParams) {
            const val = p.value;
            if (val == null) continue;
            const label =
              p.seriesName === "Trades" || p.seriesName === "Size" || p.seriesName === "Ex (all)" || p.seriesName === "Ex (>2)" || p.seriesName === "Bubble" || p.seriesName === "Burst/5s"
                ? `${val}`
                : p.seriesName === "Poly A" || p.seriesName === "Poly B"
                  ? `${(val * 100).toFixed(1)}%`
                  : formatPrice(val);
            html += `<div>${p.marker} ${p.seriesName}: <strong>${label}</strong></div>`;
          }
          return html;
        },
      },
      legend: {
        data: ["Binance Futures", "Weighted Avg", "Poly A", "Poly B", "Ex (all)", "Trades", "Size", "Ex (>2)", "Bubble", "Burst/5s"],
        top: 4,
        left: 8,
        textStyle: { fontSize: 10 },
        itemWidth: 14,
        itemHeight: 8,
      },
      grid: [
        {
          top: 8,
          right: 16,
          bottom: "22%",
          left: 16,
        },
        {
          top: "82%",
          right: 16,
          bottom: 42,
          left: 16,
        },
      ],
      xAxis: [
        {
          type: "category",
          gridIndex: 0,
          data: times,
          axisLabel: { show: false },
          axisTick: { show: false },
        },
        {
          type: "category",
          gridIndex: 1,
          data: times,
          axisLabel: {
            fontSize: 9,
            interval: labelInterval,
            formatter: (v: string) => v.slice(0, 5),
          },
          axisTick: { show: false },
        },
      ],
      yAxis: [
        {
          type: "value",
          gridIndex: 0,
          name: "Price",
          nameTextStyle: { fontSize: 10 },
          axisLabel: {
            fontSize: 9,
            formatter: (v: number) => v.toFixed(2),
          },
          splitLine: { lineStyle: { type: "dashed", opacity: 0.3 } },
          min: (val: { min: number }) => Math.floor((val.min - 30) / 20) * 20,
          max: (val: { max: number }) => Math.ceil((val.max + 30) / 20) * 20,
        },
        {
          type: "value",
          gridIndex: 0,
          name: "Prob",
          nameTextStyle: { fontSize: 10 },
          axisLabel: { fontSize: 9, formatter: (v: number) => v.toFixed(2) },
          splitLine: { show: false },
          min: 0,
          max: 1,
          position: "right",
        },
        {
          type: "value",
          gridIndex: 0,
          name: "Ex",
          nameTextStyle: { fontSize: 10 },
          axisLabel: { fontSize: 9 },
          splitLine: { show: false },
          min: 0,
          max: 50,
          position: "right",
          offset: 40,
        },
        {
          type: "value",
          gridIndex: 1,
          name: "Trades",
          nameTextStyle: { fontSize: 10 },
          axisLabel: { fontSize: 9 },
          splitLine: { show: false },
          min: 0,
          max: 50,
        },
        {
          type: "value",
          gridIndex: 1,
          name: "Size",
          nameTextStyle: { fontSize: 10 },
          axisLabel: { fontSize: 9 },
          splitLine: { show: false },
          min: 0,
          max: 4,
        },
      ],
      dataZoom: [
        {
          type: "inside",
          xAxisIndex: [0, 1],
          start: dzStart,
          end: dzEnd,
          zoomOnMouseWheel: paused ? "ctrl" : false,
          moveOnMouseWheel: true,
        },
        {
          type: "slider",
          xAxisIndex: [0, 1],
          start: dzStart,
          end: dzEnd,
          bottom: 28,
          height: 12,
        },
      ],
      series: [
        {
          name: "Binance Futures",
          type: "line",
          xAxisIndex: 0,
          yAxisIndex: 0,
          data: bncPrices,
          smooth: false,
          symbol: "none",
          lineStyle: { width: 1.5, color: "#3b82f6" },
        },
        {
          name: "Weighted Avg",
          type: "line",
          xAxisIndex: 0,
          yAxisIndex: 0,
          data: wavgPrices,
          smooth: false,
          symbol: "none",
          lineStyle: { width: 1.5, color: "#f59e0b" },
        },
        {
          name: "Poly A",
          type: "line",
          xAxisIndex: 0,
          yAxisIndex: 1,
          data: polymarketAs,
          smooth: false,
          symbol: "none",
          lineStyle: { width: 1.5, color: "#10b981", type: "dashed" },
        },
        {
          name: "Poly B",
          type: "line",
          xAxisIndex: 0,
          yAxisIndex: 1,
          data: polymarketBs,
          smooth: false,
          symbol: "none",
          lineStyle: { width: 1.5, color: "#ec4899", type: "dashed" },
        },
        {
          name: "Trades",
          type: "bar",
          xAxisIndex: 1,
          yAxisIndex: 3,
          data: tradeCounts,
          itemStyle: { color: "rgba(99, 102, 241, 0.5)" },
          markArea: {
            silent: true,
            label: { show: false },
            data: burstRegions.map((r) => [
              { xAxis: times[r.start], itemStyle: { color: r.color } },
              { xAxis: times[r.end] },
            ]),
          },
        },
        {
          name: "Size",
          type: "bar",
          xAxisIndex: 1,
          yAxisIndex: 4,
          data: tradeSizes,
          itemStyle: { color: "rgba(239, 68, 68, 0.4)" },
        },
        {
          name: "Ex (all)",
          type: "scatter",
          xAxisIndex: 0,
          yAxisIndex: 2,
          data: scatterAll,
          symbolSize: 6,
          label: {
            show: true,
            position: "top",
            fontSize: 8,
            formatter: (p: any) => {
              const val = p.data?.exchangeCount ?? 0;
              return val > 0 ? `${val}` : "";
            },
          },
        },
        {
          name: "Ex (>2)",
          type: "scatter",
          xAxisIndex: 1,
          yAxisIndex: 3,
          data: scatterGt2,
          symbolSize: 6,
          label: {
            show: true,
            position: "top",
            fontSize: 8,
            formatter: (p: any) => {
              const val = p.data?.exchangeCount ?? 0;
              return val > 0 ? `${val}` : "";
            },
          },
        },
        {
          name: "Bubble",
          type: "scatter",
          xAxisIndex: 1,
          yAxisIndex: 3,
          data: bubbleData.map((v) => (v != null ? 0 : null)),
          symbolSize: (_val: any, params: any) => {
            const v = bubbleData[params.dataIndex];
            if (v == null) return 0;
            return 4 + (v / maxBubble) * 20;
          },
          itemStyle: { color: "rgba(234, 179, 8, 0.6)" },
          label: { show: false },
        },
        {
          name: "Burst/5s",
          type: "line",
          xAxisIndex: 1,
          yAxisIndex: 3,
          data: burstIntervals5s,
          smooth: false,
          symbol: "none",
          lineStyle: { width: 1.5, color: "#f97316" },
        },
      ],
    };
  }, [history, paused, dzStart, dzEnd]);

  return (
    <div className="flex h-screen flex-col bg-background">
      {/* Top bar */}
      <div className="flex items-center justify-between border-b px-4 py-2">
        <div className="flex items-center gap-3">
          <a
            href="#"
            className="text-xs text-muted-foreground hover:text-foreground transition-colors"
          >
            ← Table
          </a>
          <span className="text-sm font-semibold">
            {header?.symbol ?? "—"} Price Chart
          </span>
          <span
            className={`inline-block h-2 w-2 rounded-full ${
              connected ? "bg-green-500" : "bg-red-500"
            }`}
          />
          {paused && (
            <span className="text-xs font-medium text-amber-500">PAUSED</span>
          )}
        </div>
        <div className="flex items-center gap-3 text-xs text-muted-foreground">
          <span>
            Bnc F: <strong className="text-foreground">{formatPrice(header?.binanceFutures ?? 0)}</strong>
          </span>
          <span>
            WAvg:{" "}
            <strong className="text-foreground">{formatPrice(header?.wavgPrice ?? 0)}</strong>
          </span>
          <span className="flex items-center gap-1">
            <span
              className={`inline-block h-2 w-2 rounded-full ${
                header?.polymarketConnected ? "bg-green-500" : "bg-red-500"
              }`}
              title={header?.polymarketStatus || (header?.polymarketConnected ? "Polymarket WS connected" : "Polymarket WS disconnected")}
            />
            <span title={header?.polymarketSlug || "unknown"}>
              Poly:{" "}
              <strong className="text-foreground">
                {header?.polymarketA != null ? `${(header.polymarketA * 100).toFixed(1)}` : "—"}%
              </strong>
              {" / "}
              <strong className="text-foreground">
                {header?.polymarketB != null ? `${(header.polymarketB * 100).toFixed(1)}` : "—"}%
              </strong>
            </span>
            <span className="text-[10px] text-muted-foreground/60 truncate max-w-[200px]" title={header?.polymarketStatus}>
              {header?.polymarketSlug || header?.polymarketStatus || "no market"}
            </span>
          </span>
          <span>
            Burst/5s:{" "}
            <strong className="text-foreground">{header?.burst.burstIntervals5s ?? "—"}</strong>
          </span>
          <span>Rolling 30s window</span>
          <button
            onClick={() => setShowInfo((v) => !v)}
            className="ml-1 inline-flex h-5 w-5 items-center justify-center rounded-full border border-border text-xs text-muted-foreground hover:bg-muted hover:text-foreground transition-colors"
            title="Metric descriptions"
          >
            ?
          </button>
        </div>
      </div>

      {showInfo && (
        <div className="border-b bg-muted/30 px-4 py-2">
          <div className="grid grid-cols-2 gap-x-6 gap-y-1 text-xs text-muted-foreground">
            <div><span className="font-medium text-foreground">Binance Futures</span> — last trade price from Binance USDT-M futures stream</div>
            <div><span className="font-medium text-foreground">Weighted Avg</span> — median-filtered (1% band) equal-weight avg of all exchange spot+future prices</div>
            <div><span className="font-medium text-foreground">Poly A/Ask</span> — best bid and best ask on the YES token from Polymarket CLOB (0–1 probability)</div>
            <div><span className="font-medium text-foreground">Trades</span> — count of Binance futures trades, rolling ~70ms window</div>
            <div><span className="font-medium text-foreground">Size</span> — total traded quantity (base asset), rolling ~70ms window</div>
            <div><span className="font-medium text-foreground">Ex (all)</span> — all unique (exchange, market) pairs with ≥1 trade, rolling ~70ms (top grid)</div>
            <div><span className="font-medium text-foreground">Ex ({'>'}2)</span> — unique (exchange, market) pairs with ≥1 trade, only when count &gt; 2 (bottom grid)</div>
        <div><span className="font-medium text-foreground">Burst/5s</span> — count of contiguous bursts (rolling 7-bucket unique exchange count ≥ 3) in the trailing 5-second window</div>
          </div>
        </div>
      )}

      {/* Chart */}
      <div className="flex-1 min-h-0 p-2">
        <ReactECharts
          ref={chartRef}
          option={option}
          style={{ width: "100%", height: "100%" }}
          opts={{ renderer: "canvas" }}
          notMerge
          onEvents={{
            dataZoom: (params: any) => {
              if (!paused) return;
              if (params.start != null && params.end != null) {
                userScrolledRef.current = true;
                setDzStart(params.start);
                setDzEnd(params.end);
              }
            },
          }}
        />
      </div>
    </div>
  );
}
