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

func runOKXSpotStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()
	for {
		urlStr := "wss://ws.okx.com:8443/ws/v5/public"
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
				instId = strings.TrimSuffix(instId, q) + "-" + q
				break
			}
		}

		sub := map[string]interface{}{
			"op": "subscribe",
			"args": []map[string]string{
				{"channel": "tickers", "instId": instId},
				{"channel": "trades", "instId": instId},
				{"channel": "books5", "instId": instId},
			},
		}
		_ = conn.WriteJSON(sub)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var update struct {
				Arg struct {
					Channel string `json:"channel"`
				} `json:"arg"`
				Data []struct {
					Last string     `json:"last"`
					Px   string     `json:"px"`
					Sz   string     `json:"sz"`
					Side string     `json:"side"`
					Bids [][]string `json:"bids"`
					Asks [][]string `json:"asks"`
				} `json:"data"`
			}
			if json.Unmarshal(msg, &update) == nil {
				if update.Arg.Channel == "tickers" && len(update.Data) > 0 {
					if price, err := strconv.ParseFloat(update.Data[0].Last, 64); err == nil {
						ch <- extPriceMsg{Exchange: "OKX_Spot", Price: price, Ts: time.Now().UnixMilli()}
					}
				} else if update.Arg.Channel == "trades" && len(update.Data) > 0 {
					var totalSize float64
					var totalPrice float64
					var buyCount, sellCount int
					for _, d := range update.Data {
						if s, err := strconv.ParseFloat(d.Sz, 64); err == nil {
							totalSize += s
						}
						if p, err := strconv.ParseFloat(d.Px, 64); err == nil {
							totalPrice += p
						}
						if d.Side == "buy" {
							buyCount++
						} else if d.Side == "sell" {
							sellCount++
						}
					}
					ch <- extTradeMsg{Exchange: "OKX_Spot", Count: len(update.Data), BuyCount: buyCount, SellCount: sellCount, TotalPrice: totalPrice, Ts: time.Now().UnixMilli()}
				} else if update.Arg.Channel == "books5" && len(update.Data) > 0 {
					bidTotal := 0.0
					bid13Sum := 0.0
					for i, r := range update.Data[0].Bids {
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
					for i, r := range update.Data[0].Asks {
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
						ch <- extObMsg{Exchange: "OKX_Spot", BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: time.Now().UnixMilli()}
					}
				}
			}
		}
		_ = conn.Close()
		time.Sleep(time.Second)
	}
}

func runOKXFuturesStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()
	for {
		urlStr := "wss://ws.okx.com:8443/ws/v5/public"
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
				instId = strings.TrimSuffix(instId, q) + "-" + q + "-SWAP"
				break
			}
		}

		sub := map[string]interface{}{
			"op": "subscribe",
			"args": []map[string]string{
				{"channel": "tickers", "instId": instId},
				{"channel": "trades", "instId": instId},
				{"channel": "books5", "instId": instId},
			},
		}
		_ = conn.WriteJSON(sub)

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var update struct {
				Arg struct {
					Channel string `json:"channel"`
				} `json:"arg"`
				Data []struct {
					Last string     `json:"last"`
					Px   string     `json:"px"`
					Side string     `json:"side"`
					Bids [][]string `json:"bids"`
					Asks [][]string `json:"asks"`
				} `json:"data"`
			}
			if json.Unmarshal(msg, &update) == nil {
				if update.Arg.Channel == "tickers" && len(update.Data) > 0 {
					if price, err := strconv.ParseFloat(update.Data[0].Last, 64); err == nil {
						ch <- extPriceMsg{Exchange: "OKX_Future", Price: price, Ts: time.Now().UnixMilli()}
					}
				} else if update.Arg.Channel == "trades" && len(update.Data) > 0 {
					var totalPrice float64
					var buyCount, sellCount int
					for _, d := range update.Data {
						if p, err := strconv.ParseFloat(d.Px, 64); err == nil {
							totalPrice += p
						}
						if d.Side == "buy" {
							buyCount++
						} else if d.Side == "sell" {
							sellCount++
						}
					}
					ch <- extTradeMsg{Exchange: "OKX_Future", Count: len(update.Data), BuyCount: buyCount, SellCount: sellCount, TotalPrice: totalPrice, Ts: time.Now().UnixMilli()}
				} else if update.Arg.Channel == "books5" && len(update.Data) > 0 {
					bidTotal := 0.0
					bid13Sum := 0.0
					for i, r := range update.Data[0].Bids {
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
					for i, r := range update.Data[0].Asks {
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
						ch <- extObMsg{Exchange: "OKX_Future", BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: time.Now().UnixMilli()}
					}
				}
			}
		}
		_ = conn.Close()
		time.Sleep(time.Second)
	}
}
