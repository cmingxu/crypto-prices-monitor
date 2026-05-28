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

func runHyperliquidFuturesStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()
	for {
		urlStr := "wss://api.hyperliquid.xyz/ws"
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
				instId = strings.TrimSuffix(instId, q)
				break
			}
		}

		sub1 := map[string]interface{}{
			"method": "subscribe",
			"subscription": map[string]interface{}{
				"type": "trades",
				"coin": instId,
			},
		}
		_ = conn.WriteJSON(sub1)

		sub2 := map[string]interface{}{
			"method": "subscribe",
			"subscription": map[string]interface{}{
				"type": "l2Book",
				"coin": instId,
			},
		}
		_ = conn.WriteJSON(sub2)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}

			var wrapper struct {
				Channel string          `json:"channel"`
				Data    json.RawMessage `json:"data"`
			}
			if json.Unmarshal(msg, &wrapper) == nil {
				if wrapper.Channel == "trades" {
					var data []struct {
						Px   string `json:"px"`
						Sz   string `json:"sz"`
						Side string `json:"side"`
					}
					if json.Unmarshal(wrapper.Data, &data) == nil && len(data) > 0 {
						var totalPrice float64
						var buyCount, sellCount int
						for _, d := range data {
							if p, err := strconv.ParseFloat(d.Px, 64); err == nil {
								totalPrice += p
							}
							if d.Side == "B" {
								buyCount++
							} else if d.Side == "A" {
								sellCount++
							}
						}
						ts := time.Now().UnixMilli()
						if price, err := strconv.ParseFloat(data[0].Px, 64); err == nil {
							ch <- extPriceMsg{Exchange: "Hyperliquid_Future", Price: price, Ts: ts}
						}
						ch <- extTradeMsg{Exchange: "Hyperliquid_Future", Count: len(data), BuyCount: buyCount, SellCount: sellCount, TotalPrice: totalPrice, Ts: ts}
					}
				} else if wrapper.Channel == "l2Book" {
					var data struct {
						Levels [][]struct {
							Px string `json:"px"`
							Sz string `json:"sz"`
						} `json:"levels"`
					}
					if json.Unmarshal(wrapper.Data, &data) == nil && len(data.Levels) >= 2 {
						bidTotal := 0.0
						bid13Sum := 0.0
						for i, r := range data.Levels[0] {
							if sz, err := strconv.ParseFloat(r.Sz, 64); err == nil {
								bidTotal += sz
								if i < 3 {
									bid13Sum += sz
								}
							}
						}
						askTotal := 0.0
						ask13Sum := 0.0
						for i, r := range data.Levels[1] {
							if sz, err := strconv.ParseFloat(r.Sz, 64); err == nil {
								askTotal += sz
								if i < 3 {
									ask13Sum += sz
								}
							}
						}
						total := bidTotal + askTotal
						if total > 0 {
							bidPct := (bidTotal / total) * 100.0
							askPct := 100.0 - bidPct
							ch <- extObMsg{Exchange: "Hyperliquid_Future", BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: time.Now().UnixMilli()}
						}
					}
				}
			}
		}
		_ = conn.Close()
		time.Sleep(time.Second)
	}
}
