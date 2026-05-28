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

func runBybitSpotStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()
	for {
		urlStr := "wss://stream.bybit.com/v5/public/spot"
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
			"args": []string{
				"tickers." + strings.ToUpper(symbol),
				"publicTrade." + strings.ToUpper(symbol),
				"orderbook.50." + strings.ToUpper(symbol),
			},
		}
		_ = conn.WriteJSON(sub)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var update struct {
				Topic string          `json:"topic"`
				Data  json.RawMessage `json:"data"`
			}
			if json.Unmarshal(msg, &update) == nil {
				if strings.HasPrefix(update.Topic, "tickers.") {
					var data struct {
						LastPrice string `json:"lastPrice"`
					}
					if json.Unmarshal(update.Data, &data) == nil && data.LastPrice != "" {
						if price, err := strconv.ParseFloat(data.LastPrice, 64); err == nil {
							ch <- extPriceMsg{Exchange: "Bybit_Spot", Price: price, Ts: time.Now().UnixMilli()}
						}
					}
				} else if strings.HasPrefix(update.Topic, "publicTrade.") {
					var data []struct {
						V      string `json:"v"`
						P      string `json:"p"`
						S      string `json:"S"`
						Symbol string `json:"s"`
					}
					if json.Unmarshal(update.Data, &data) == nil && len(data) > 0 {
						var totalSize float64
						var totalPrice float64
						var buyCount, sellCount int
						for _, d := range data {
							if s, err := strconv.ParseFloat(d.V, 64); err == nil {
								totalSize += s
							}
							if p, err := strconv.ParseFloat(d.P, 64); err == nil {
								totalPrice += p
							}
							side := strings.ToLower(d.S)
							if side == "buy" {
								buyCount++
							} else if side == "sell" {
								sellCount++
							}
						}
						ch <- extTradeMsg{Exchange: "Bybit_Spot", Count: len(data), BuyCount: buyCount, SellCount: sellCount, TotalPrice: totalPrice, Ts: time.Now().UnixMilli()}
					}
				} else if strings.HasPrefix(update.Topic, "orderbook.") {
					var data struct {
						B [][]string `json:"b"`
						A [][]string `json:"a"`
					}
					if json.Unmarshal(update.Data, &data) == nil {
						bidTotal := 0.0
						bid13Sum := 0.0
						for i, r := range data.B {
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
						for i, r := range data.A {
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
							ch <- extObMsg{Exchange: "Bybit_Spot", BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: time.Now().UnixMilli()}
						}
					}
				}
			}
		}
		_ = conn.Close()
		time.Sleep(time.Second)
	}
}

func runBybitFuturesStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()
	for {
		urlStr := "wss://stream.bybit.com/v5/public/linear"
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
			"args": []string{
				"tickers." + strings.ToUpper(symbol),
				"publicTrade." + strings.ToUpper(symbol),
				"orderbook.50." + strings.ToUpper(symbol),
			},
		}
		_ = conn.WriteJSON(sub)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var update struct {
				Topic string          `json:"topic"`
				Data  json.RawMessage `json:"data"`
			}
			if json.Unmarshal(msg, &update) == nil {
				if strings.HasPrefix(update.Topic, "tickers.") {
					var data struct {
						LastPrice string `json:"lastPrice"`
					}
					if json.Unmarshal(update.Data, &data) == nil && data.LastPrice != "" {
						if price, err := strconv.ParseFloat(data.LastPrice, 64); err == nil {
							ch <- extPriceMsg{Exchange: "Bybit_Future", Price: price, Ts: time.Now().UnixMilli()}
						}
					}
				} else if strings.HasPrefix(update.Topic, "publicTrade.") {
					var data []struct {
						P      string `json:"p"`
						S      string `json:"S"`
						Symbol string `json:"s"`
					}
					if json.Unmarshal(update.Data, &data) == nil && len(data) > 0 {
						var totalPrice float64
						var buyCount, sellCount int
						for _, d := range data {
							if p, err := strconv.ParseFloat(d.P, 64); err == nil {
								totalPrice += p
							}
							side := strings.ToLower(d.S)
							if side == "buy" {
								buyCount++
							} else if side == "sell" {
								sellCount++
							}
						}
						ch <- extTradeMsg{Exchange: "Bybit_Future", Count: len(data), BuyCount: buyCount, SellCount: sellCount, TotalPrice: totalPrice, Ts: time.Now().UnixMilli()}
					}
				} else if strings.HasPrefix(update.Topic, "orderbook.") {
					var data struct {
						B [][]string `json:"b"`
						A [][]string `json:"a"`
					}
					if json.Unmarshal(update.Data, &data) == nil {
						bidTotal := 0.0
						bid13Sum := 0.0
						for i, r := range data.B {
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
						for i, r := range data.A {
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
							ch <- extObMsg{Exchange: "Bybit_Future", BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: time.Now().UnixMilli()}
						}
					}
				}
			}
		}
		_ = conn.Close()
		time.Sleep(time.Second)
	}
}
