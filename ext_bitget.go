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

func runBitgetSpotStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()
	for {
		urlStr := "wss://ws.bitget.com/v2/ws/public"
		dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment}
		if proxyURL != nil {
			dialer.Proxy = func(*http.Request) (*url.URL, error) { return proxyURL, nil }
		}
		conn, _, err := dialer.Dial(urlStr, nil)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		sub := map[string]interface{}{
			"op": "subscribe",
			"args": []map[string]string{
				{
					"instType": "SPOT",
					"channel":  "ticker",
					"instId":   strings.ToUpper(symbol),
				},
				{
					"instType": "SPOT",
					"channel":  "trade",
					"instId":   strings.ToUpper(symbol),
				},
				{
					"instType": "SPOT",
					"channel":  "books5",
					"instId":   strings.ToUpper(symbol),
				},
			},
		}
		_ = conn.WriteJSON(sub)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var update struct {
				Action string `json:"action"`
				Arg    struct {
					Channel string `json:"channel"`
				} `json:"arg"`
				Data json.RawMessage `json:"data"`
			}
			if json.Unmarshal(msg, &update) == nil {
				if update.Action == "snapshot" && update.Arg.Channel == "ticker" {
					var data []struct {
						LastPr string `json:"lastPr"`
					}
					if json.Unmarshal(update.Data, &data) == nil && len(data) > 0 {
						if price, err := strconv.ParseFloat(data[0].LastPr, 64); err == nil {
							ch <- extPriceMsg{Exchange: "Bitget_Spot", Price: price, Ts: time.Now().UnixMilli()}
						}
					}
				} else if (update.Action == "snapshot" || update.Action == "update") && update.Arg.Channel == "trade" {
					var data []struct {
						Price string `json:"price"`
						Side  string `json:"side"`
					}
					if json.Unmarshal(update.Data, &data) == nil && len(data) > 0 {
						var totalPrice float64
						var buyCount, sellCount int
						for _, d := range data {
							if p, err := strconv.ParseFloat(d.Price, 64); err == nil {
								totalPrice += p
							}
							if d.Side == "buy" {
								buyCount++
							} else if d.Side == "sell" {
								sellCount++
							}
						}
						ch <- extTradeMsg{Exchange: "Bitget_Spot", Count: len(data), BuyCount: buyCount, SellCount: sellCount, TotalPrice: totalPrice, Ts: time.Now().UnixMilli()}
					}
				} else if (update.Action == "snapshot" || update.Action == "update") && update.Arg.Channel == "books5" {
					var data []struct {
						Asks [][]string `json:"asks"`
						Bids [][]string `json:"bids"`
					}
					if json.Unmarshal(update.Data, &data) == nil && len(data) > 0 {
						bidTotal := 0.0
						bid13Sum := 0.0
						for i, r := range data[0].Bids {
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
						for i, r := range data[0].Asks {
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
							ch <- extObMsg{Exchange: "Bitget_Spot", BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: time.Now().UnixMilli()}
						}
					}
				}
			}
		}
		_ = conn.Close()
		time.Sleep(time.Second)
	}
}

func runBitgetFuturesStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()
	for {
		urlStr := "wss://ws.bitget.com/v2/ws/public"
		dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment}
		if proxyURL != nil {
			dialer.Proxy = func(*http.Request) (*url.URL, error) { return proxyURL, nil }
		}
		conn, _, err := dialer.Dial(urlStr, nil)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		sub := map[string]interface{}{
			"op": "subscribe",
			"args": []map[string]string{
				{
					"instType": "USDT-FUTURES",
					"channel":  "ticker",
					"instId":   strings.ToUpper(symbol),
				},
				{
					"instType": "USDT-FUTURES",
					"channel":  "trade",
					"instId":   strings.ToUpper(symbol),
				},
				{
					"instType": "USDT-FUTURES",
					"channel":  "books5",
					"instId":   strings.ToUpper(symbol),
				},
			},
		}
		_ = conn.WriteJSON(sub)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var update struct {
				Action string `json:"action"`
				Arg    struct {
					Channel string `json:"channel"`
				} `json:"arg"`
				Data json.RawMessage `json:"data"`
			}
			if json.Unmarshal(msg, &update) == nil {
				if update.Action == "snapshot" && update.Arg.Channel == "ticker" {
					var data []struct {
						LastPr string `json:"lastPr"`
					}
					if json.Unmarshal(update.Data, &data) == nil && len(data) > 0 {
						if price, err := strconv.ParseFloat(data[0].LastPr, 64); err == nil {
							ch <- extPriceMsg{Exchange: "Bitget_Future", Price: price, Ts: time.Now().UnixMilli()}
						}
					}
				} else if (update.Action == "snapshot" || update.Action == "update") && update.Arg.Channel == "trade" {
					var data []struct {
						Price any    `json:"price"`
						Side  string `json:"side"`
					}
					if json.Unmarshal(update.Data, &data) == nil && len(data) > 0 {
						var totalPrice float64
						var buyCount, sellCount int
						for _, d := range data {
							if p, ok := parseFloatAny(d.Price); ok {
								totalPrice += p
							}
							if d.Side == "buy" {
								buyCount++
							} else if d.Side == "sell" {
								sellCount++
							}
						}
						ch <- extTradeMsg{Exchange: "Bitget_Future", Count: len(data), BuyCount: buyCount, SellCount: sellCount, TotalPrice: totalPrice, Ts: time.Now().UnixMilli()}
					}
				} else if (update.Action == "snapshot" || update.Action == "update") && update.Arg.Channel == "books5" {
					var data []struct {
						Asks [][]string `json:"asks"`
						Bids [][]string `json:"bids"`
					}
					if json.Unmarshal(update.Data, &data) == nil && len(data) > 0 {
						bidTotal := 0.0
						bid13Sum := 0.0
						for i, r := range data[0].Bids {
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
						for i, r := range data[0].Asks {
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
							ch <- extObMsg{Exchange: "Bitget_Future", BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: time.Now().UnixMilli()}
						}
					}
				}
			}
		}
		_ = conn.Close()
		time.Sleep(time.Second)
	}
}
