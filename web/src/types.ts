export type Venue = {
  spot: number;
  spotCount: number;
  spotBuyCount: number;
  spotSellCount: number;
  spotBidPct?: number;
  spotAskPct?: number;
  spotBid13Sum?: number;
  spotAsk13Sum?: number;
  future: number;
  futureCount: number;
  futureBuyCount: number;
  futureSellCount: number;
  bidPct?: number;
  askPct?: number;
  bid13Sum?: number;
  ask13Sum?: number;
};

export type IntervalRow = {
  tsMs: number;
  burst: boolean;
  avgPrice: number;
  tradeCount: number;
  buyCount: number;
  sellCount: number;
  totalSize: number;
  bidPct: number;
  askPct: number;
  wavgPrice?: number;
  polymarketA?: number;
  polymarketB?: number;
  polymarketSlug?: string;
  uniqueExchanges: number;
  venues: Record<string, Venue>;
};

export type BurstInfo = {
  active: boolean;
  activeTrades: number;
  bursts5m: number;
  avgIntervalMs: number;
  lastDiff: number;
  lastTrades: number;
  burstIntervals5s: number;
};

export type SnapshotHeader = {
  symbol: string;
  tsMs: number;
  intervalMs: number;
  binanceFutures: number;
  bidPct: number;
  askPct: number;
  bid13Sum: number;
  ask13Sum: number;
  wavgPrice?: number;
  polymarketA?: number;
  polymarketB?: number;
  polymarketSlug?: string;
  polymarketConnected?: boolean;
  polymarketStatus?: string;
  burst: BurstInfo;
};

export type Snapshot = SnapshotHeader & {
  rows: IntervalRow[];
};

export type UpdateMsg = SnapshotHeader & {
  row?: IntervalRow;
};

export type WsMessage = { type: string; data?: unknown };

export function isSnapshot(v: unknown): v is Snapshot {
  if (!v || typeof v !== "object") return false;
  const o = v as Partial<Snapshot>;
  return (
    typeof o.symbol === "string" &&
    typeof o.tsMs === "number" &&
    typeof o.intervalMs === "number" &&
    typeof o.binanceFutures === "number" &&
    typeof o.bidPct === "number" &&
    typeof o.askPct === "number" &&
    typeof o.bid13Sum === "number" &&
    typeof o.ask13Sum === "number" &&
    typeof o.burst === "object" &&
    Array.isArray(o.rows)
  );
}

export function isUpdateMsg(v: unknown): v is UpdateMsg {
  if (!v || typeof v !== "object") return false;
  const o = v as Partial<UpdateMsg>;
  return (
    typeof o.symbol === "string" &&
    typeof o.tsMs === "number" &&
    typeof o.intervalMs === "number" &&
    typeof o.binanceFutures === "number" &&
    typeof o.bidPct === "number" &&
    typeof o.askPct === "number" &&
    typeof o.bid13Sum === "number" &&
    typeof o.ask13Sum === "number" &&
    typeof o.burst === "object"
  );
}
