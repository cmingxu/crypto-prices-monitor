package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

type priceChangeMsg struct {
	EventType    string `json:"event_type"`
	Market       string `json:"market"`
	Timestamp    string `json:"timestamp"`
	PriceChanges []struct {
		AssetID string `json:"asset_id"`
		Price   string `json:"price"`
		Size    string `json:"size"`
		Side    string `json:"side"`
		BestBid string `json:"best_bid"`
		BestAsk string `json:"best_ask"`
	} `json:"price_changes"`
}

type marketInfo struct {
	UpTokenID   string `json:"up_token_id"`
	DownTokenID string `json:"down_token_id"`
	Slug        string `json:"slug"`
	Question    string `json:"question"`
}

type activeSlugResponse struct {
	Symbol     string    `json:"symbol"`
	Interval   string    `json:"interval"`
	SeriesSlug string    `json:"series_slug"`
	ActiveSlug string    `json:"active_slug"`
	Question   string    `json:"question"`
	UpTokenID  string    `json:"up_token_id"`
	DownTokenID string   `json:"down_token_id"`
	Next       *marketInfo `json:"next"`
}

func httpClient() *http.Client {
	client := &http.Client{Timeout: 10 * time.Second}
	proxyURL := getProxyURL()
	if proxyURL != nil {
		client.Transport = &http.Transport{Proxy: http.ProxyURL(proxyURL)}
	}
	return client
}

// fetchMarket calls the active-slug API and returns current + next market token IDs.
func fetchMarket(symbol string) (currentHexIDs []string, nextHexIDs []string, slug, question string, ok bool) {
	code := strings.ToLower(strings.TrimSuffix(strings.TrimSuffix(strings.ToUpper(symbol), "USDT"), "USD"))
	apiURL := fmt.Sprintf("http://54.247.196.24:8080/api/markets/active-slug/%s", url.PathEscape(code))

	resp, err := httpClient().Get(apiURL)
	if err != nil {
		// Retry with raw symbol
		apiURL = fmt.Sprintf("http://54.247.196.24:8080/api/markets/active-slug/%s", url.PathEscape(strings.ToLower(symbol)))
		resp, err = httpClient().Get(apiURL)
		if err != nil {
			return nil, nil, "", "", false
		}
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return nil, nil, "", "", false
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, "", "", false
	}

	var result activeSlugResponse
	if err := json.Unmarshal(body, &result); err != nil {
		log.Printf("[polymarket] API unmarshal error: %v body=%.200s", err, string(body))
		return nil, nil, "", "", false
	}

	if result.UpTokenID == "" || result.DownTokenID == "" {
		return nil, nil, "", "", false
	}

	currentHexIDs = []string{result.UpTokenID, result.DownTokenID}

	if result.Next != nil && result.Next.UpTokenID != "" && result.Next.DownTokenID != "" {
		nextHexIDs = []string{result.Next.UpTokenID, result.Next.DownTokenID}
	}

	return currentHexIDs, nextHexIDs, result.ActiveSlug, result.Question, true
}

func parsePrice(s string) float64 {
	var v float64
	if _, err := fmt.Sscanf(s, "%f", &v); err != nil {
		return 0
	}
	return v
}

func runPolymarketStream(symbol string, ch chan<- any) {
	proxyURL := getProxyURL()

	// Track next market tokens to preload.
	var nextTokens []string

	for {
		// Fetch current + next market from API.
		currentTokens, nextToks, slug, question, ok := fetchMarket(symbol)
		if !ok {
			log.Printf("[polymarket] market fetch failed, retrying in 5s")
			time.Sleep(5 * time.Second)
			continue
		}
		nextTokens = nextToks

		// Subscribe to current tokens. If we have next tokens, preload them too.
		allTokens := currentTokens
		if len(nextTokens) == 2 {
			allTokens = append(allTokens, nextTokens...)
		}

		ch <- polymarketStatusMsg{Connected: false, Slug: slug, Question: question, Status: fmt.Sprintf("current: %s", slug)}

		// Expire 5 seconds before the next 5-minute boundary.
		now := time.Now()
		nextBoundary := now.Truncate(5 * time.Minute).Add(5 * time.Minute)
		expiry := nextBoundary.Add(-5 * time.Second)

		reason := runPolymarketWS(allTokens, slug, question, proxyURL, ch, expiry)
		_ = reason
	}
}

type assetAsks map[string]float64

func runPolymarketWS(hexIDs []string, slug, question string, proxyURL *url.URL, ch chan<- any, expiry time.Time) string {
	urlStr := "wss://ws-subscriptions-clob.polymarket.com/ws/market"
	dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment}
	if proxyURL != nil {
		dialer.Proxy = func(*http.Request) (*url.URL, error) { return proxyURL, nil }
	}

	conn, _, err := dialer.Dial(urlStr, nil)
	if err != nil {
		log.Printf("[polymarket] ws dial error: %v", err)
		time.Sleep(time.Second)
		return fmt.Sprintf("dial error: %v", err)
	}
	ch <- polymarketStatusMsg{Connected: true, Slug: slug, Question: question, Status: fmt.Sprintf("live: %s", slug)}

	sub := map[string]any{
		"assets_ids": hexIDs,
		"type":       "market",
	}
	if err := conn.WriteJSON(sub); err != nil {
		log.Printf("[polymarket] subscribe error: %v", err)
		conn.Close()
		time.Sleep(time.Second)
		return fmt.Sprintf("subscribe error: %v", err)
	}
	log.Printf("[polymarket] subscribed %d tokens for %s", len(hexIDs), slug)

	askCh := make(chan assetAsks, 1)
	readDone := make(chan error, 1)

	go func() {
		defer close(readDone)
		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				readDone <- err
				return
			}

			msgStr := string(msg)
			if msgStr == "PONG" {
				continue
			}

			var pc priceChangeMsg
			if err := json.Unmarshal(msg, &pc); err != nil || pc.EventType != "price_change" {
				continue
			}

			asks := make(assetAsks)
			for _, e := range pc.PriceChanges {
				asks[e.AssetID] = parsePrice(e.BestAsk)
			}

			if len(asks) == 2 {
				select {
				case askCh <- asks:
				default:
				}
			}
		}
	}()

	pingDone := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-pingDone:
				return
			case <-ticker.C:
				if err := conn.WriteMessage(websocket.TextMessage, []byte("PING")); err != nil {
					return
				}
			}
		}
	}()

	expiryTimer := time.NewTimer(time.Until(expiry))
	defer expiryTimer.Stop()
	reason := "market expired"

	for {
		select {
		case <-expiryTimer.C:
			conn.Close()
			reason = "market expired"
			goto cleanup

		case err := <-readDone:
			log.Printf("[polymarket] read error: %v", err)
			reason = fmt.Sprintf("read error: %v", err)
			goto cleanup

		case asks := <-askCh:
			now := time.Now().UnixMilli()
			var ids []string
			for id := range asks {
				ids = append(ids, id)
			}
			if len(ids) == 2 {
				if asks[ids[0]] > asks[ids[1]] {
					ids[0], ids[1] = ids[1], ids[0]
				}
				ch <- extPriceMsg{Exchange: "Polymarket_A", Price: asks[ids[0]], Ts: now}
				ch <- extPriceMsg{Exchange: "Polymarket_B", Price: asks[ids[1]], Ts: now}
			}
		}
	}

cleanup:
	close(pingDone)
	conn.Close()
	return reason
}
