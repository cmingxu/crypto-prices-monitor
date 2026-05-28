import React, { useEffect, useMemo, useRef, useState } from "react";

import { Badge } from "./components/ui/badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "./components/ui/card";
import { useCryptoData } from "./hooks/useCryptoData";
import type { IntervalRow, SnapshotHeader } from "./types";

function formatPrice(n: number) {
  if (!Number.isFinite(n) || n <= 0) return "—";
  return new Intl.NumberFormat(undefined, {
    maximumFractionDigits: 2,
    minimumFractionDigits: 2
  }).format(n);
}

function formatCount(n: number) {
  if (!Number.isFinite(n) || n <= 0) return "—";
  return new Intl.NumberFormat(undefined, { maximumFractionDigits: 0 }).format(n);
}

function formatPct(n: number) {
  if (!Number.isFinite(n)) return "—";
  return `${n.toFixed(1)}%`;
}

function DiffSpan({ price, refPrice }: { price?: number; refPrice?: number }) {
  if (!price || !refPrice || price <= 0 || refPrice <= 0) return null;
  const diff = price - refPrice;
  const color = diff >= 0 ? "text-green-500" : "text-red-500";
  const sign = diff >= 0 ? "+" : "";
  return (
    <span className={`ml-1 text-[11px] font-normal ${color}`}>
      {sign}{diff.toFixed(2)}
    </span>
  );
}

function formatMs(n: number) {
  if (!Number.isFinite(n) || n <= 0) return "—";
  if (n >= 1000) return `${(n / 1000).toFixed(2)}s`;
  return `${Math.round(n)}ms`;
}

function pad2(n: number) {
  return n < 10 ? `0${n}` : `${n}`;
}

function pad3(n: number) {
  if (n < 10) return `00${n}`;
  if (n < 100) return `0${n}`;
  return `${n}`;
}

function formatMMSSMMM(tsMs: number) {
  if (!Number.isFinite(tsMs) || tsMs <= 0) return "—";
  const d = new Date(tsMs);
  return `${pad2(d.getMinutes())}:${pad2(d.getSeconds())}:${pad3(d.getMilliseconds())}`;
}

const VENUE_ORDER = ["Binance", "OKX", "Bybit", "Gate", "Bitget", "Hyperliquid"];

const TableRow = React.memo(({ row }: { row: IntervalRow }) => {
  const rowTime = formatMMSSMMM(row.tsMs);
  return (
    <tr className={row.burst ? "bg-primary/10" : "hover:bg-muted/40"}>
      <td className="border-b px-2 py-1 font-mono">{rowTime}</td>
      <td className="border-b px-2 py-1">
        {row.burst ? <Badge>Yes</Badge> : <Badge variant="secondary">No</Badge>}
      </td>
      <td className="border-b px-2 py-1">{formatPrice(row.avgPrice)}</td>
      <td className="border-b px-2 py-1">
        <div>{formatCount(row.tradeCount)}</div>
        {row.tradeCount > 0 && (
          <div className="text-[10px] text-muted-foreground whitespace-nowrap">
            <span className="text-green-500">B:{formatCount(row.buyCount)}</span> / <span className="text-red-500">S:{formatCount(row.sellCount)}</span>
          </div>
        )}
      </td>
      <td className="border-b px-2 py-1">{row.totalSize.toFixed(4)}</td>
      <td className="border-b px-2 py-1">
        <div className="text-[10px] text-muted-foreground whitespace-nowrap">
          <span className="text-green-500">B:{formatPct(row.bidPct)}</span> / <span className="text-red-500">A:{formatPct(row.askPct)}</span>
        </div>
      </td>
      {VENUE_ORDER.map((name) => {
        const v = row.venues[name];
        const spotHigh = (v?.spotCount ?? 0) > 3;
        const futureHigh = (v?.futureCount ?? 0) > 3;
        const binanceSpot = row.venues["Binance"]?.spot ?? 0;
        const binanceFuture = row.avgPrice;

        if (name === "Binance") {
          return (
            <td key={`${row.tsMs}-${name}-spot`} className={`border-b px-2 py-1 ${spotHigh ? "bg-yellow-500/20" : ""}`}>
              <div>
                {formatPrice(v?.spot ?? 0)}
                <span className={spotHigh ? "font-bold text-yellow-600 dark:text-yellow-500" : "text-muted-foreground"}>
                  {" "}
                  ({formatCount(v?.spotCount ?? 0)})
                </span>
              </div>
              {(v?.spotCount ?? 0) > 0 && (
                <div className="text-[10px] text-muted-foreground whitespace-nowrap">
                  <span className="text-green-500">B:{formatCount(v?.spotBuyCount ?? 0)}</span> / <span className="text-red-500">S:{formatCount(v?.spotSellCount ?? 0)}</span>
                </div>
              )}
            </td>
          );
        }

        return (
          <React.Fragment key={`${row.tsMs}-${name}`}>
            {name !== "Hyperliquid" && (
              <td className={`border-b px-2 py-1 ${spotHigh ? "bg-yellow-500/20" : ""}`}>
                <div>
                  {formatPrice(v?.spot ?? 0)}
                  <DiffSpan price={v?.spot} refPrice={binanceSpot} />
                  <span className={spotHigh ? "font-bold text-yellow-600 dark:text-yellow-500" : "text-muted-foreground"}>
                    {" "}
                    ({formatCount(v?.spotCount ?? 0)})
                  </span>
                </div>
                {(v?.spotCount ?? 0) > 0 && (
                  <div className="text-[10px] text-muted-foreground whitespace-nowrap">
                    <span className="text-green-500">B:{formatCount(v?.spotBuyCount ?? 0)}</span> / <span className="text-red-500">S:{formatCount(v?.spotSellCount ?? 0)}</span>
                  </div>
                )}
              </td>
            )}
            <td className={`border-b px-2 py-1 ${futureHigh ? "bg-yellow-500/20" : ""}`}>
              <div>
                {formatPrice(v?.future ?? 0)}
                <DiffSpan price={v?.future} refPrice={binanceFuture} />
                <span className={futureHigh ? "font-bold text-yellow-600 dark:text-yellow-500" : "text-muted-foreground"}>
                  {" "}
                  ({formatCount(v?.futureCount ?? 0)})
                </span>
              </div>
              {(v?.futureCount ?? 0) > 0 && (
                <div className="text-[10px] text-muted-foreground whitespace-nowrap">
                  <span className="text-green-500">B:{formatCount(v?.futureBuyCount ?? 0)}</span> / <span className="text-red-500">S:{formatCount(v?.futureSellCount ?? 0)}</span>
                </div>
              )}
            </td>
          </React.Fragment>
        );
      })}
    </tr>
  );
});

export default function App() {
  const { connected, header, rows } = useCryptoData();
  const [paused, setPaused] = useState(false);
  const pausedRef = useRef(false);
  const latestRef = useRef<{ header: SnapshotHeader | null; rows: IntervalRow[] }>({
    header: null,
    rows: []
  });
  const tableScrollRef = useRef<HTMLDivElement | null>(null);

  const [displayRows, setDisplayRows] = useState<IntervalRow[]>([]);

  // Keep displayRows in sync with live data, respecting pause
  useEffect(() => {
    latestRef.current = { header, rows };
    if (!paused) {
      setDisplayRows(rows);
    }
  }, [header, rows, paused]);

  useEffect(() => {
    pausedRef.current = paused;
  }, [paused]);

  const statusText = useMemo(() => {
    if (connected) return "Connected";
    if (header) return "Reconnecting";
    return "Connecting";
  }, [connected, header]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.code === "Space") {
        e.preventDefault();
        setPaused((p) => {
          const next = !p;
          if (!next) {
            setDisplayRows(latestRef.current.rows?.slice(0, 400) ?? []);
            if (tableScrollRef.current) tableScrollRef.current.scrollTop = 0;
          }
          return next;
        });
      }
      if (!paused) return;
      if (e.code !== "ArrowDown" && e.code !== "ArrowUp") return;
      const el = tableScrollRef.current;
      if (!el) return;
      e.preventDefault();
      const delta = e.code === "ArrowDown" ? 60 : -60;
      el.scrollTop = el.scrollTop + delta;
    };
    window.addEventListener("keydown", onKeyDown);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
    };
  }, [paused]);

  useEffect(() => {
    if (paused) return;
    const el = tableScrollRef.current;
    if (!el) return;
    el.scrollTop = 0;
  }, [paused, rows.length]);

  const lastUpdate = header?.tsMs ? formatMMSSMMM(header.tsMs) : "—";

  const latest = rows?.[0] ?? null;
  const venues = latest?.venues ?? {};
  const burst = header?.burst ?? null;

  return (
    <div className="min-h-screen bg-[radial-gradient(1200px_800px_at_20%_10%,hsl(var(--primary)/0.25),transparent_55%),radial-gradient(1000px_700px_at_90%_20%,hsl(var(--destructive)/0.18),transparent_60%)]">
      <div className="flex w-full flex-col gap-3 px-4 py-4">
        <div className="flex items-center justify-between gap-3">
          <div className="flex min-w-0 items-center gap-3">
            <div className="truncate text-sm font-semibold tracking-tight">Crypto Prices Monitor</div>
            <Badge variant="outline">{header?.symbol ?? "—"}</Badge>
          </div>
          <div className="flex items-center gap-2">
            <a
              href="#chart1"
              className="text-xs text-muted-foreground hover:text-foreground transition-colors underline underline-offset-2"
            >
              Chart 1 →
            </a>
            <a
              href="#chart2"
              className="text-xs text-muted-foreground hover:text-foreground transition-colors underline underline-offset-2"
            >
              Chart 2 →
            </a>
            <Badge variant={paused ? "secondary" : "outline"}>{paused ? "Paused" : "Live"}</Badge>
            <Badge variant={connected ? "default" : "secondary"}>{statusText}</Badge>
            {burst?.active ? <Badge>BURST</Badge> : <Badge variant="outline">No Burst</Badge>}
          </div>
        </div>

        <div className="grid grid-cols-1 gap-4 lg:grid-cols-6">
          <Card>
            <CardHeader className="p-4">
              <CardTitle className="text-base">Binance Futures</CardTitle>
              <CardDescription className="text-xs">Last trade price</CardDescription>
            </CardHeader>
            <CardContent className="flex flex-col justify-between gap-3 p-4 pt-0">
              <div className="text-2xl font-bold tracking-tight">{formatPrice(header?.binanceFutures ?? 0)}</div>
              <div className="flex flex-col gap-1 text-xs text-muted-foreground">
                <div>Update: {lastUpdate}</div>
                <div>
                  Bid: {formatPct(header?.bidPct ?? 0)} / Ask: {formatPct(header?.askPct ?? 0)}
                  <span className="ml-2 whitespace-nowrap">
                    (Σ1-3: {formatCount(header?.bid13Sum ?? 0)} / {formatCount(header?.ask13Sum ?? 0)})
                  </span>
                </div>
                <div>Interval: {header?.intervalMs ?? 0}ms</div>
              </div>
            </CardContent>
          </Card>

          <Card className="border-primary/40 bg-primary/5">
            <CardHeader className="p-4">
              <CardTitle className="text-base">Weighted Avg Price</CardTitle>
              <CardDescription className="text-xs">Median-filtered (1%), equal weights</CardDescription>
            </CardHeader>
            <CardContent className="flex flex-col justify-between gap-3 p-4 pt-0">
              <div className="text-2xl font-bold tracking-tight">{formatPrice(header?.wavgPrice ?? 0)}</div>
              <div className="flex flex-col gap-1 text-xs text-muted-foreground">
                <DiffSpan price={header?.wavgPrice} refPrice={header?.binanceFutures} />
                {header?.wavgPrice && header?.binanceFutures ? (
                  <div>vs Binance F: {(header.wavgPrice - header.binanceFutures).toFixed(2)}</div>
                ) : null}
              </div>
            </CardContent>
          </Card>

          {VENUE_ORDER.filter(n => n !== "Binance").map((name) => {
            const v = venues[name];
            const binanceFuture = header?.binanceFutures ?? 0;
            const binanceSpot = venues["Binance"]?.spot ?? 0;
            return (
              <Card key={name}>
                <CardHeader className="p-4">
                  <CardTitle className="text-base">{name}</CardTitle>
                  <CardDescription className="text-xs">{name === "Hyperliquid" ? "Future" : "Future / Spot"}</CardDescription>
                </CardHeader>
                <CardContent className="flex flex-col gap-2 p-4 pt-0">
                  <div className="flex items-center justify-between">
                    <div className="text-xs text-muted-foreground">Future</div>
                    <div className="text-right">
                      <div className="font-semibold">
                        {formatPrice(v?.future ?? 0)}
                        <DiffSpan price={v?.future} refPrice={binanceFuture} />
                      </div>
                      <div className="text-xs text-muted-foreground">
                        Bid: {formatPct(v?.bidPct ?? 0)} / Ask: {formatPct(v?.askPct ?? 0)}
                        <span className="ml-2 whitespace-nowrap">
                          (Σ1-3: {formatCount(v?.bid13Sum ?? 0)} / {formatCount(v?.ask13Sum ?? 0)})
                        </span>
                      </div>
                    </div>
                  </div>
                  {name !== "Hyperliquid" && (
                    <div className="flex items-center justify-between">
                      <div className="text-xs text-muted-foreground">Spot</div>
                      <div className="text-right">
                        <div className="font-semibold">
                          {formatPrice(v?.spot ?? 0)}
                          <DiffSpan price={v?.spot} refPrice={binanceSpot} />
                        </div>
                        <div className="text-xs text-muted-foreground">
                          Bid: {formatPct(v?.spotBidPct ?? 0)} / Ask: {formatPct(v?.spotAskPct ?? 0)}
                          <span className="ml-2 whitespace-nowrap">
                            (Σ1-3: {formatCount(v?.spotBid13Sum ?? 0)} / {formatCount(v?.spotAsk13Sum ?? 0)})
                          </span>
                        </div>
                      </div>
                    </div>
                  )}
                </CardContent>
              </Card>
            );
          })}
        </div>

        <Card>
          <CardHeader className="p-4">
            <CardTitle className="text-base">Recent Intervals</CardTitle>
            <CardDescription>
              Shows up to 400 rows. Space pauses auto-append (use mouse wheel or ↑/↓ to scroll).
            </CardDescription>
          </CardHeader>
          <CardContent className="p-0">
            <div className="max-h-[70vh] overflow-auto" ref={tableScrollRef}>
              <table className="min-w-[980px] w-full border-collapse text-xs">
                <thead>
                  <tr className="sticky top-0 bg-card text-left text-muted-foreground">
                    <th className="border-b px-2 py-1">Time</th>
                    <th className="border-b px-2 py-1">Burst</th>
                    <th className="border-b px-2 py-1">Avg</th>
                    <th className="border-b px-2 py-1">Count(B/S)</th>
                    <th className="border-b px-2 py-1">Size</th>
                    <th className="border-b px-2 py-1">Bnc F B/A</th>
                    {VENUE_ORDER.map((name) => (
                      <React.Fragment key={name}>
                        {name !== "Hyperliquid" && <th className="border-b px-2 py-1">{name === "Binance" ? "Bnc S" : `${name} S`}</th>}
                        {name !== "Binance" && <th className="border-b px-2 py-1">{name} F</th>}
                      </React.Fragment>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {displayRows.map((row) => (
                    <TableRow key={row.tsMs} row={row} />
                  ))}
                </tbody>
              </table>
            </div>
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
