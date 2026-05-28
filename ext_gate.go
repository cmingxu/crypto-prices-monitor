package main

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

func runGateSpotStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()
	for {
		urlStr := "wss://api.gateio.ws/ws/v4/"
		dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment}
		if proxyURL != nil {
			dialer.Proxy = func(*http.Request) (*url.URL, error) { return proxyURL, nil }
		}
		conn, _, err := dialer.Dial(urlStr, nil)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		instId := strings.ToUpper(symbol)
		for _, q := range []string{"USDT", "USDC", "USD"} {
			if strings.HasSuffix(instId, q) {
				instId = strings.TrimSuffix(instId, q) + "_" + q
				break
			}
		}

		sub1 := map[string]interface{}{
			"time":    time.Now().Unix(),
			"channel": "spot.tickers",
			"event":   "subscribe",
			"payload": []string{instId},
		}
		_ = conn.WriteJSON(sub1)

		sub2 := map[string]interface{}{
			"time":    time.Now().Unix(),
			"channel": "spot.trades",
			"event":   "subscribe",
			"payload": []string{instId},
		}
		_ = conn.WriteJSON(sub2)

		sub3 := map[string]interface{}{
			"time":    time.Now().Unix(),
			"channel": "spot.order_book",
			"event":   "subscribe",
			"payload": []string{instId, "20", "0"},
		}
		_ = conn.WriteJSON(sub3)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var update struct {
				Channel string          `json:"channel"`
				Event   string          `json:"event"`
				Result  json.RawMessage `json:"result"`
			}
			if json.Unmarshal(msg, &update) == nil && update.Event == "update" {
				if update.Channel == "spot.tickers" {
					var result struct {
						Last string `json:"last"`
					}
					if json.Unmarshal(update.Result, &result) == nil && result.Last != "" {
						if price, err := strconv.ParseFloat(result.Last, 64); err == nil {
							ch <- extPriceMsg{Exchange: "Gate_Spot", Price: price, Ts: time.Now().UnixMilli()}
						}
					}
				} else if update.Channel == "spot.trades" {
					// In Gate spot, trades result is typically a single object or an array.
					// Let's try to parse as an object first (which it is for single updates)
					var single struct {
						Id    int64  `json:"id"`
						Price string `json:"price"`
						Side  string `json:"side"`
					}
					if json.Unmarshal(update.Result, &single) == nil && single.Id != 0 {
						var p float64
						if price, err := strconv.ParseFloat(single.Price, 64); err == nil {
							p = price
						}
						buyCount, sellCount := 0, 0
						if single.Side == "buy" {
							buyCount++
						} else if single.Side == "sell" {
							sellCount++
						}
						ch <- extTradeMsg{Exchange: "Gate_Spot", Count: 1, BuyCount: buyCount, SellCount: sellCount, TotalPrice: p, Ts: time.Now().UnixMilli()}
					} else {
						var result []struct {
							Price string `json:"price"`
							Side  string `json:"side"`
						}
						if json.Unmarshal(update.Result, &result) == nil && len(result) > 0 {
							var totalPrice float64
							var buyCount, sellCount int
							for _, r := range result {
								if p, err := strconv.ParseFloat(r.Price, 64); err == nil {
									totalPrice += p
								}
								if r.Side == "buy" {
									buyCount++
								} else if r.Side == "sell" {
									sellCount++
								}
							}
							ch <- extTradeMsg{Exchange: "Gate_Spot", Count: len(result), BuyCount: buyCount, SellCount: sellCount, TotalPrice: totalPrice, Ts: time.Now().UnixMilli()}
						}
					}
				} else if update.Channel == "spot.order_book" {
					var result struct {
						Asks [][]string `json:"asks"`
						Bids [][]string `json:"bids"`
					}
					if json.Unmarshal(update.Result, &result) == nil {
						bidTotal := 0.0
						bid13Sum := 0.0
						for i, r := range result.Bids {
							if len(r) >= 2 {
								if sz, err := strconv.ParseFloat(r[1], 64); err == nil {
									bidTotal += sz
									if i < 3 {
										bid13Sum += sz
									}
								}
							}
						}
						askTotal := 0.0
						ask13Sum := 0.0
						for i, r := range result.Asks {
							if len(r) >= 2 {
								if sz, err := strconv.ParseFloat(r[1], 64); err == nil {
									askTotal += sz
									if i < 3 {
										ask13Sum += sz
									}
								}
							}
						}
						total := bidTotal + askTotal
						if total > 0 {
							bidPct := (bidTotal / total) * 100.0
							askPct := 100.0 - bidPct
							ch <- extObMsg{Exchange: "Gate_Spot", BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: time.Now().UnixMilli()}
						}
					}
				}
			}
		}
		_ = conn.Close()
		time.Sleep(time.Second)
	}
}

func runGateFuturesStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()
	for {
		urlStr := "wss://fx-ws.gateio.ws/v4/ws/usdt"
		dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment}
		if proxyURL != nil {
			dialer.Proxy = func(*http.Request) (*url.URL, error) { return proxyURL, nil }
		}
		conn, _, err := dialer.Dial(urlStr, nil)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		instId := strings.ToUpper(symbol)
		for _, q := range []string{"USDT", "USDC", "USD"} {
			if strings.HasSuffix(instId, q) {
				instId = strings.TrimSuffix(instId, q) + "_" + q
				break
			}
		}

		sub1 := map[string]interface{}{
			"time":    time.Now().Unix(),
			"channel": "futures.tickers",
			"event":   "subscribe",
			"payload": []string{instId},
		}
		_ = conn.WriteJSON(sub1)

		sub2 := map[string]interface{}{
			"time":    time.Now().Unix(),
			"channel": "futures.trades",
			"event":   "subscribe",
			"payload": []string{instId},
		}
		_ = conn.WriteJSON(sub2)

		sub3 := map[string]interface{}{
			"time":    time.Now().Unix(),
			"channel": "futures.order_book",
			"event":   "subscribe",
			"payload": []string{instId, "20", "0"},
		}
		_ = conn.WriteJSON(sub3)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var update struct {
				Channel string          `json:"channel"`
				Event   string          `json:"event"`
				Result  json.RawMessage `json:"result"`
			}
			if json.Unmarshal(msg, &update) == nil && (update.Event == "update" || update.Event == "all") {
				if update.Channel == "futures.tickers" {
					var result []struct {
						Last string `json:"last"`
					}
					if json.Unmarshal(update.Result, &result) == nil && len(result) > 0 {
						if price, err := strconv.ParseFloat(result[0].Last, 64); err == nil {
							ch <- extPriceMsg{Exchange: "Gate_Future", Price: price, Ts: time.Now().UnixMilli()}
						}
					}
				} else if update.Channel == "futures.trades" {
					var result []struct {
						Price any `json:"price"`
						Size  any `json:"size"`
					}
					if json.Unmarshal(update.Result, &result) == nil && len(result) > 0 {
						var totalPrice float64
						var buyCount, sellCount int
						for _, r := range result {
							if p, ok := parseFloatAny(r.Price); ok {
								totalPrice += p
							}
							if s, ok := parseFloatAny(r.Size); ok {
								if s > 0 {
									buyCount++
								} else if s < 0 {
									sellCount++
								}
							}
						}
						ch <- extTradeMsg{Exchange: "Gate_Future", Count: len(result), BuyCount: buyCount, SellCount: sellCount, TotalPrice: totalPrice, Ts: time.Now().UnixMilli()}
					}
				} else if update.Channel == "futures.order_book" {
					var result struct {
						Asks []struct {
							P string `json:"p"`
							S int    `json:"s"`
						} `json:"asks"`
						Bids []struct {
							P string `json:"p"`
							S int    `json:"s"`
						} `json:"bids"`
					}
					if json.Unmarshal(update.Result, &result) == nil {
						bidTotal := 0.0
						bid13Sum := 0.0
						for i, r := range result.Bids {
							bidTotal += float64(r.S)
							if i < 3 {
								bid13Sum += float64(r.S)
							}
						}
						askTotal := 0.0
						ask13Sum := 0.0
						for i, r := range result.Asks {
							askTotal += float64(r.S)
							if i < 3 {
								ask13Sum += float64(r.S)
							}
						}
						total := bidTotal + askTotal
						if total > 0 {
							bidPct := (bidTotal / total) * 100.0
							askPct := 100.0 - bidPct
							ch <- extObMsg{Exchange: "Gate_Future", BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: time.Now().UnixMilli()}
						}
					}
				}
			}
		}
		_ = conn.Close()
		time.Sleep(time.Second)
	}
}
