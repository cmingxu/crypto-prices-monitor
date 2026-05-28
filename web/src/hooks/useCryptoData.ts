import { useEffect, useRef, useState } from "react";
import type { IntervalRow, SnapshotHeader, WsMessage } from "../types";
import { isSnapshot, isUpdateMsg } from "../types";

function wsURL() {
  const isHttps = window.location.protocol === "https:";
  const proto = isHttps ? "wss" : "ws";
  const host = window.location.host;
  if (import.meta.env.DEV) {
    return `${proto}://localhost:8080/ws`;
  }
  return `${proto}://${host}/ws`;
}

export function useCryptoData() {
  const [connected, setConnected] = useState(false);
  const [header, setHeader] = useState<SnapshotHeader | null>(null);
  const [rows, setRows] = useState<IntervalRow[]>([]);
  const retryRef = useRef(0);
  const wsRef = useRef<WebSocket | null>(null);
  const latestRef = useRef<{ header: SnapshotHeader | null; rows: IntervalRow[] }>({
    header: null,
    rows: [],
  });

  useEffect(() => {
    let stopped = false;

    const connect = () => {
      if (stopped) return;

      const ws = new WebSocket(wsURL());
      wsRef.current = ws;

      ws.onopen = () => {
        retryRef.current = 0;
        setConnected(true);
      };

      ws.onclose = () => {
        setConnected(false);
        if (stopped) return;
        const attempt = Math.min(10, retryRef.current + 1);
        retryRef.current = attempt;
        const delayMs = Math.min(10_000, 350 * attempt * attempt);
        window.setTimeout(connect, delayMs);
      };

      ws.onerror = () => {
        try {
          ws.close();
        } catch {
          return;
        }
      };

      ws.onmessage = (ev) => {
        try {
          const msg = JSON.parse(ev.data) as WsMessage;
          if (msg && msg.type === "snapshot" && isSnapshot(msg.data)) {
            const nextHeader: SnapshotHeader = {
              symbol: msg.data.symbol,
              tsMs: msg.data.tsMs,
              intervalMs: msg.data.intervalMs,
              binanceFutures: msg.data.binanceFutures,
              bidPct: msg.data.bidPct,
              askPct: msg.data.askPct,
              bid13Sum: msg.data.bid13Sum,
              ask13Sum: msg.data.ask13Sum,
              wavgPrice: msg.data.wavgPrice,
              polymarketA: msg.data.polymarketA,
              polymarketB: msg.data.polymarketB,
              polymarketSlug: msg.data.polymarketSlug,
              polymarketConnected: msg.data.polymarketConnected,
              polymarketStatus: msg.data.polymarketStatus,
              burst: msg.data.burst,
            };
            const nextRows = (msg.data.rows ?? []).slice(0, 400);
            latestRef.current = { header: nextHeader, rows: nextRows };
            setHeader(nextHeader);
            setRows(nextRows);
          } else if (msg && msg.type === "update" && isUpdateMsg(msg.data)) {
            const nextHeader: SnapshotHeader = {
              symbol: msg.data.symbol,
              tsMs: msg.data.tsMs,
              intervalMs: msg.data.intervalMs,
              binanceFutures: msg.data.binanceFutures,
              bidPct: msg.data.bidPct,
              askPct: msg.data.askPct,
              bid13Sum: msg.data.bid13Sum,
              ask13Sum: msg.data.ask13Sum,
              wavgPrice: msg.data.wavgPrice,
              polymarketA: msg.data.polymarketA,
              polymarketB: msg.data.polymarketB,
              polymarketSlug: msg.data.polymarketSlug,
              polymarketConnected: msg.data.polymarketConnected,
              polymarketStatus: msg.data.polymarketStatus,
              burst: msg.data.burst,
            };
            latestRef.current.header = nextHeader;
            setHeader(nextHeader);

            if (msg.data.row) {
              const r = msg.data.row;
              setRows((prev) => {
                if (prev.length > 0 && prev[0].tsMs === r.tsMs) {
                  const next = prev.slice();
                  next[0] = r;
                  return next;
                }
                const next = [r, ...prev];
                if (next.length > 400) next.length = 400;
                latestRef.current.rows = next;
                return next;
              });
            }
          }
        } catch {
          return;
        }
      };
    };

    connect();
    return () => {
      stopped = true;
      setConnected(false);
      try {
        wsRef.current?.close();
      } catch {
        return;
      }
    };
  }, []);

  return { connected, header, rows };
}
