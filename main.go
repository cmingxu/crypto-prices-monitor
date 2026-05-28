package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"mime"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

type AggregatedData struct {
	StartTime                  time.Time
	TotalPrice                 float64
	TotalSize                  float64
	Count                      int
	BuyCount                   int
	SellCount                  int
	BidPct                     float64
	AskPct                     float64
	IsBurst                    bool
	OkxSpot                    float64
	OkxFuture                  float64
	BybitSpot                  float64
	BybitFuture                float64
	GateSpot                   float64
	GateFuture                 float64
	BitgetSpot                 float64
	BitgetFuture               float64
	HyperliquidFuture          float64
	BinanceSpot                float64
	BinanceFuture              float64
	WeightedAvgPrice           float64
	PolymarketA              float64
	PolymarketB              float64
	PolymarketSlug             string
	OkxSpotCount               int
	OkxSpotBuyCount            int
	OkxSpotSellCount           int
	OkxFutureCount             int
	OkxFutureBuyCount          int
	OkxFutureSellCount         int
	BybitSpotCount             int
	BybitSpotBuyCount          int
	BybitSpotSellCount         int
	BybitFutureCount           int
	BybitFutureBuyCount        int
	BybitFutureSellCount       int
	GateSpotCount              int
	GateSpotBuyCount           int
	GateSpotSellCount          int
	GateFutureCount            int
	GateFutureBuyCount         int
	GateFutureSellCount        int
	BitgetSpotCount            int
	BitgetSpotBuyCount         int
	BitgetSpotSellCount        int
	BitgetFutureCount          int
	BitgetFutureBuyCount       int
	BitgetFutureSellCount      int
	HyperliquidFutureCount     int
	HyperliquidFutureBuyCount  int
	HyperliquidFutureSellCount int
	BinanceSpotCount           int
	BinanceSpotBuyCount        int
	BinanceSpotSellCount       int

	OkxFutureBidPct         float64
	OkxFutureAskPct         float64
	OkxSpotBidPct           float64
	OkxSpotAskPct           float64
	BybitFutureBidPct       float64
	BybitFutureAskPct       float64
	BybitSpotBidPct         float64
	BybitSpotAskPct         float64
	GateFutureBidPct        float64
	GateFutureAskPct        float64
	GateSpotBidPct          float64
	GateSpotAskPct          float64
	BitgetFutureBidPct      float64
	BitgetFutureAskPct      float64
	BitgetSpotBidPct        float64
	BitgetSpotAskPct        float64
	HyperliquidFutureBidPct float64
	HyperliquidFutureAskPct float64

	OkxFutureBid13Sum         float64
	OkxFutureAsk13Sum         float64
	OkxSpotBid13Sum           float64
	OkxSpotAsk13Sum           float64
	BybitFutureBid13Sum       float64
	BybitFutureAsk13Sum       float64
	BybitSpotBid13Sum         float64
	BybitSpotAsk13Sum         float64
	GateFutureBid13Sum        float64
	GateFutureAsk13Sum        float64
	GateSpotBid13Sum          float64
	GateSpotAsk13Sum          float64
	BitgetFutureBid13Sum      float64
	BitgetFutureAsk13Sum      float64
	BitgetSpotBid13Sum        float64
	BitgetSpotAsk13Sum        float64
	HyperliquidFutureBid13Sum float64
	HyperliquidFutureAsk13Sum float64

	OkxSpotTradeTotal           float64
	OkxFutureTradeTotal         float64
	BybitSpotTradeTotal         float64
	BybitFutureTradeTotal       float64
	GateSpotTradeTotal          float64
	GateFutureTradeTotal        float64
	BitgetSpotTradeTotal        float64
	BitgetFutureTradeTotal      float64
	HyperliquidFutureTradeTotal float64
	BinanceSpotTradeTotal       float64

	UniqueExchanges int
}

type burst struct {
	StartMs    int64
	EndMs      int64
	TradeCount int
	StartPrice float64
	EndPrice   float64
}

type exBurst struct {
	StartMs int64
	EndMs   int64
}

type ExchangeData struct {
	History    []AggregatedData
	CurrentAgg *AggregatedData

	LastTradePrice float64

	LastBidPct   float64
	LastAskPct   float64
	LastBid13Sum float64
	LastAsk13Sum float64

	OkxSpotPrice           float64
	OkxFuturePrice         float64
	BybitSpotPrice         float64
	BybitFuturePrice       float64
	GateSpotPrice          float64
	GateFuturePrice        float64
	BitgetSpotPrice        float64
	BitgetFuturePrice      float64
	HyperliquidFuturePrice float64
	BinanceSpotPrice       float64

	OkxFutureBidPct         float64
	OkxFutureAskPct         float64
	OkxSpotBidPct           float64
	OkxSpotAskPct           float64
	BybitFutureBidPct       float64
	BybitFutureAskPct       float64
	BybitSpotBidPct         float64
	BybitSpotAskPct         float64
	GateFutureBidPct        float64
	GateFutureAskPct        float64
	GateSpotBidPct          float64
	GateSpotAskPct          float64
	BitgetFutureBidPct      float64
	BitgetFutureAskPct      float64
	BitgetSpotBidPct        float64
	BitgetSpotAskPct        float64
	HyperliquidFutureBidPct float64
	HyperliquidFutureAskPct float64

	OkxFutureBid13Sum         float64
	OkxFutureAsk13Sum         float64
	OkxSpotBid13Sum           float64
	OkxSpotAsk13Sum           float64
	BybitFutureBid13Sum       float64
	BybitFutureAsk13Sum       float64
	BybitSpotBid13Sum         float64
	BybitSpotAsk13Sum         float64
	GateFutureBid13Sum        float64
	GateFutureAsk13Sum        float64
	GateSpotBid13Sum          float64
	GateSpotAsk13Sum          float64
	BitgetFutureBid13Sum      float64
	BitgetFutureAsk13Sum      float64
	BitgetSpotBid13Sum        float64
	BitgetSpotAsk13Sum        float64
	HyperliquidFutureBid13Sum float64
	HyperliquidFutureAsk13Sum float64

	WeightedAvgPrice float64
	PolymarketA   float64
	PolymarketB    float64
	PolymarketSlug  string
	PolymarketConnected bool
	PolymarketStatus    string

	currentExchanges map[string]struct{}

	burstActive     bool
	burstStartMs    int64
	burstLastMs     int64
	burstTradeCount int
	burstStartPrice float64
	burstEndPrice   float64
	bursts          []burst

	exBurstActive bool
	exBurstStart  int64
	exBurstLast   int64
	exBursts      []exBurst
}

type tradeMsg struct {
	Price      float64
	Size       float64
	TradeCount int
	BuyCount   int
	SellCount  int
	Ts         int64
}

type obMsg struct {
	BidPct   float64
	AskPct   float64
	Bid13Sum float64
	Ask13Sum float64
	Ts       int64
}

type extObMsg struct {
	Exchange string
	BidPct   float64
	AskPct   float64
	Bid13Sum float64
	Ask13Sum float64
	Ts       int64
}

type extPriceMsg struct {
	Exchange string
	Price    float64
	Ts       int64
}

type extTradeMsg struct {
	Exchange   string
	Count      int
	BuyCount   int
	SellCount  int
	TotalPrice float64
	Ts         int64
}

type polymarketStatusMsg struct {
	Connected bool
	Slug      string
	Question  string
	Status    string // human-readable step description
}

type engine struct {
	mu     sync.RWMutex
	symbol string
	data   *ExchangeData
}

func newEngine(symbol string) *engine {
	return &engine{
		symbol: symbol,
		data:   &ExchangeData{},
	}
}

func (e *engine) onTrade(u tradeMsg) {
	data := e.data

	ts := u.Ts
	if ts <= 0 {
		ts = time.Now().UnixMilli()
	}
	e.ensureBucketLocked(ts)

	if data.currentExchanges == nil {
		data.currentExchanges = make(map[string]struct{})
	}
	data.currentExchanges["Binance_Future"] = struct{}{}

	data.LastTradePrice = u.Price
	data.CurrentAgg.TotalPrice += u.Price * float64(u.TradeCount)
	data.CurrentAgg.TotalSize += u.Size
	data.CurrentAgg.Count += u.TradeCount
	data.CurrentAgg.BuyCount += u.BuyCount
	data.CurrentAgg.SellCount += u.SellCount
	data.CurrentAgg.BidPct = data.LastBidPct
	data.CurrentAgg.AskPct = data.LastAskPct

	if data.burstActive {
		data.CurrentAgg.IsBurst = true
	}

	if data.CurrentAgg.Count >= 5 {
		data.CurrentAgg.IsBurst = true
		if !data.burstActive {
			data.burstActive = true
			data.burstStartMs = data.CurrentAgg.StartTime.UnixMilli()
			data.burstStartPrice = u.Price
			data.burstTradeCount = 0
		}
		data.burstLastMs = ts
		data.burstEndPrice = u.Price
	}

	if data.burstActive {
		data.burstTradeCount += u.TradeCount
	}
}

func (e *engine) onOrderbook(u obMsg) {
	data := e.data
	if u.Ts > 0 {
		e.ensureBucketLocked(u.Ts)
	}
	data.LastBidPct = u.BidPct
	data.LastAskPct = u.AskPct
	data.LastBid13Sum = u.Bid13Sum
	data.LastAsk13Sum = u.Ask13Sum
	if data.CurrentAgg != nil {
		data.CurrentAgg.BidPct = u.BidPct
		data.CurrentAgg.AskPct = u.AskPct
	}
}

func (e *engine) onExtOrderbook(u extObMsg) {
	data := e.data
	if u.Ts > 0 {
		e.ensureBucketLocked(u.Ts)
	}
	switch u.Exchange {
	case "OKX_Future":
		data.OkxFutureBidPct = u.BidPct
		data.OkxFutureAskPct = u.AskPct
		data.OkxFutureBid13Sum = u.Bid13Sum
		data.OkxFutureAsk13Sum = u.Ask13Sum
		if data.CurrentAgg != nil {
			data.CurrentAgg.OkxFutureBidPct = u.BidPct
			data.CurrentAgg.OkxFutureAskPct = u.AskPct
			data.CurrentAgg.OkxFutureBid13Sum = u.Bid13Sum
			data.CurrentAgg.OkxFutureAsk13Sum = u.Ask13Sum
		}
	case "OKX_Spot":
		data.OkxSpotBidPct = u.BidPct
		data.OkxSpotAskPct = u.AskPct
		data.OkxSpotBid13Sum = u.Bid13Sum
		data.OkxSpotAsk13Sum = u.Ask13Sum
		if data.CurrentAgg != nil {
			data.CurrentAgg.OkxSpotBidPct = u.BidPct
			data.CurrentAgg.OkxSpotAskPct = u.AskPct
			data.CurrentAgg.OkxSpotBid13Sum = u.Bid13Sum
			data.CurrentAgg.OkxSpotAsk13Sum = u.Ask13Sum
		}
	case "Bybit_Future":
		data.BybitFutureBidPct = u.BidPct
		data.BybitFutureAskPct = u.AskPct
		data.BybitFutureBid13Sum = u.Bid13Sum
		data.BybitFutureAsk13Sum = u.Ask13Sum
		if data.CurrentAgg != nil {
			data.CurrentAgg.BybitFutureBidPct = u.BidPct
			data.CurrentAgg.BybitFutureAskPct = u.AskPct
			data.CurrentAgg.BybitFutureBid13Sum = u.Bid13Sum
			data.CurrentAgg.BybitFutureAsk13Sum = u.Ask13Sum
		}
	case "Bybit_Spot":
		data.BybitSpotBidPct = u.BidPct
		data.BybitSpotAskPct = u.AskPct
		data.BybitSpotBid13Sum = u.Bid13Sum
		data.BybitSpotAsk13Sum = u.Ask13Sum
		if data.CurrentAgg != nil {
			data.CurrentAgg.BybitSpotBidPct = u.BidPct
			data.CurrentAgg.BybitSpotAskPct = u.AskPct
			data.CurrentAgg.BybitSpotBid13Sum = u.Bid13Sum
			data.CurrentAgg.BybitSpotAsk13Sum = u.Ask13Sum
		}
	case "Gate_Future":
		data.GateFutureBidPct = u.BidPct
		data.GateFutureAskPct = u.AskPct
		data.GateFutureBid13Sum = u.Bid13Sum
		data.GateFutureAsk13Sum = u.Ask13Sum
		if data.CurrentAgg != nil {
			data.CurrentAgg.GateFutureBidPct = u.BidPct
			data.CurrentAgg.GateFutureAskPct = u.AskPct
			data.CurrentAgg.GateFutureBid13Sum = u.Bid13Sum
			data.CurrentAgg.GateFutureAsk13Sum = u.Ask13Sum
		}
	case "Gate_Spot":
		data.GateSpotBidPct = u.BidPct
		data.GateSpotAskPct = u.AskPct
		data.GateSpotBid13Sum = u.Bid13Sum
		data.GateSpotAsk13Sum = u.Ask13Sum
		if data.CurrentAgg != nil {
			data.CurrentAgg.GateSpotBidPct = u.BidPct
			data.CurrentAgg.GateSpotAskPct = u.AskPct
			data.CurrentAgg.GateSpotBid13Sum = u.Bid13Sum
			data.CurrentAgg.GateSpotAsk13Sum = u.Ask13Sum
		}
	case "Bitget_Future":
		data.BitgetFutureBidPct = u.BidPct
		data.BitgetFutureAskPct = u.AskPct
		data.BitgetFutureBid13Sum = u.Bid13Sum
		data.BitgetFutureAsk13Sum = u.Ask13Sum
		if data.CurrentAgg != nil {
			data.CurrentAgg.BitgetFutureBidPct = u.BidPct
			data.CurrentAgg.BitgetFutureAskPct = u.AskPct
			data.CurrentAgg.BitgetFutureBid13Sum = u.Bid13Sum
			data.CurrentAgg.BitgetFutureAsk13Sum = u.Ask13Sum
		}
	case "Hyperliquid_Future":
		data.HyperliquidFutureBidPct = u.BidPct
		data.HyperliquidFutureAskPct = u.AskPct
		data.HyperliquidFutureBid13Sum = u.Bid13Sum
		data.HyperliquidFutureAsk13Sum = u.Ask13Sum
		if data.CurrentAgg != nil {
			data.CurrentAgg.HyperliquidFutureBidPct = u.BidPct
			data.CurrentAgg.HyperliquidFutureAskPct = u.AskPct
			data.CurrentAgg.HyperliquidFutureBid13Sum = u.Bid13Sum
			data.CurrentAgg.HyperliquidFutureAsk13Sum = u.Ask13Sum
		}
	case "Bitget_Spot":
		data.BitgetSpotBidPct = u.BidPct
		data.BitgetSpotAskPct = u.AskPct
		data.BitgetSpotBid13Sum = u.Bid13Sum
		data.BitgetSpotAsk13Sum = u.Ask13Sum
		if data.CurrentAgg != nil {
			data.CurrentAgg.BitgetSpotBidPct = u.BidPct
			data.CurrentAgg.BitgetSpotAskPct = u.AskPct
			data.CurrentAgg.BitgetSpotBid13Sum = u.Bid13Sum
			data.CurrentAgg.BitgetSpotAsk13Sum = u.Ask13Sum
		}
	}
}

func (e *engine) onExtPrice(u extPriceMsg) {
	data := e.data
	if u.Ts > 0 {
		e.ensureBucketLocked(u.Ts)
	}
	switch u.Exchange {
	case "OKX_Spot":
		data.OkxSpotPrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.OkxSpot = u.Price
		}
	case "OKX_Future":
		data.OkxFuturePrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.OkxFuture = u.Price
		}
	case "Bybit_Spot":
		data.BybitSpotPrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.BybitSpot = u.Price
		}
	case "Bybit_Future":
		data.BybitFuturePrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.BybitFuture = u.Price
		}
	case "Gate_Spot":
		data.GateSpotPrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.GateSpot = u.Price
		}
	case "Gate_Future":
		data.GateFuturePrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.GateFuture = u.Price
		}
	case "Bitget_Spot":
		data.BitgetSpotPrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.BitgetSpot = u.Price
		}
	case "Bitget_Future":
		data.BitgetFuturePrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.BitgetFuture = u.Price
		}
	case "Hyperliquid_Future":
		data.HyperliquidFuturePrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.HyperliquidFuture = u.Price
		}
	case "Binance_Spot":
		data.BinanceSpotPrice = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.BinanceSpot = u.Price
		}
	case "Polymarket_A":
		data.PolymarketA = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.PolymarketA = u.Price
		}
	case "Polymarket_B":
		data.PolymarketB = u.Price
		if data.CurrentAgg != nil {
			data.CurrentAgg.PolymarketB = u.Price
		}
	}
}

func (e *engine) onExtTrade(u extTradeMsg) {
	data := e.data
	if u.Ts > 0 {
		e.ensureBucketLocked(u.Ts)
	} else if data.CurrentAgg == nil {
		e.ensureBucketLocked(time.Now().UnixMilli())
	}

	if data.currentExchanges == nil {
		data.currentExchanges = make(map[string]struct{})
	}
	data.currentExchanges[u.Exchange] = struct{}{}

	switch u.Exchange {
	case "OKX_Spot":
		data.CurrentAgg.OkxSpotCount += u.Count
		data.CurrentAgg.OkxSpotBuyCount += u.BuyCount
		data.CurrentAgg.OkxSpotSellCount += u.SellCount
		data.CurrentAgg.OkxSpotTradeTotal += u.TotalPrice
	case "OKX_Future":
		data.CurrentAgg.OkxFutureCount += u.Count
		data.CurrentAgg.OkxFutureBuyCount += u.BuyCount
		data.CurrentAgg.OkxFutureSellCount += u.SellCount
		data.CurrentAgg.OkxFutureTradeTotal += u.TotalPrice
	case "Bybit_Spot":
		data.CurrentAgg.BybitSpotCount += u.Count
		data.CurrentAgg.BybitSpotBuyCount += u.BuyCount
		data.CurrentAgg.BybitSpotSellCount += u.SellCount
		data.CurrentAgg.BybitSpotTradeTotal += u.TotalPrice
	case "Bybit_Future":
		data.CurrentAgg.BybitFutureCount += u.Count
		data.CurrentAgg.BybitFutureBuyCount += u.BuyCount
		data.CurrentAgg.BybitFutureSellCount += u.SellCount
		data.CurrentAgg.BybitFutureTradeTotal += u.TotalPrice
	case "Gate_Spot":
		data.CurrentAgg.GateSpotCount += u.Count
		data.CurrentAgg.GateSpotBuyCount += u.BuyCount
		data.CurrentAgg.GateSpotSellCount += u.SellCount
		data.CurrentAgg.GateSpotTradeTotal += u.TotalPrice
	case "Gate_Future":
		data.CurrentAgg.GateFutureCount += u.Count
		data.CurrentAgg.GateFutureBuyCount += u.BuyCount
		data.CurrentAgg.GateFutureSellCount += u.SellCount
		data.CurrentAgg.GateFutureTradeTotal += u.TotalPrice
	case "Bitget_Spot":
		data.CurrentAgg.BitgetSpotCount += u.Count
		data.CurrentAgg.BitgetSpotBuyCount += u.BuyCount
		data.CurrentAgg.BitgetSpotSellCount += u.SellCount
		data.CurrentAgg.BitgetSpotTradeTotal += u.TotalPrice
	case "Bitget_Future":
		data.CurrentAgg.BitgetFutureCount += u.Count
		data.CurrentAgg.BitgetFutureBuyCount += u.BuyCount
		data.CurrentAgg.BitgetFutureSellCount += u.SellCount
		data.CurrentAgg.BitgetFutureTradeTotal += u.TotalPrice
	case "Hyperliquid_Future":
		data.CurrentAgg.HyperliquidFutureCount += u.Count
		data.CurrentAgg.HyperliquidFutureBuyCount += u.BuyCount
		data.CurrentAgg.HyperliquidFutureSellCount += u.SellCount
		data.CurrentAgg.HyperliquidFutureTradeTotal += u.TotalPrice
	case "Binance_Spot":
		data.CurrentAgg.BinanceSpotCount += u.Count
		data.CurrentAgg.BinanceSpotBuyCount += u.BuyCount
		data.CurrentAgg.BinanceSpotSellCount += u.SellCount
		data.CurrentAgg.BinanceSpotTradeTotal += u.TotalPrice
	}
}

func (e *engine) onTick(now time.Time) {
	data := e.data
	data.updateBurstOnTick(now.UnixMilli())
	data.updateExBurstOnTick(now.UnixMilli())

	e.ensureBucketLocked(now.UnixMilli())
}

func (e *engine) ensureBucketLocked(tsMs int64) {
	if tsMs <= 0 {
		tsMs = time.Now().UnixMilli()
	}
	now := time.UnixMilli(tsMs)
	bucketStart := now.Truncate(10 * time.Millisecond)
	data := e.data
	if data.CurrentAgg == nil || !data.CurrentAgg.StartTime.Equal(bucketStart) {
		e.rollBucketLocked(bucketStart)
	}
}

func (e *engine) rollBucketLocked(bucketStart time.Time) {
	data := e.data
	if data.CurrentAgg != nil {
		if data.currentExchanges != nil {
			data.CurrentAgg.UniqueExchanges = len(data.currentExchanges)
		}
		prev := *data.CurrentAgg
		data.History = append([]AggregatedData{prev}, data.History...)
		if len(data.History) > 400 {
			data.History = data.History[:400]
		}
	}

	data.currentExchanges = make(map[string]struct{})

	wavg := calculateWeightedAveragePrice(data)

	data.CurrentAgg = &AggregatedData{
		StartTime:                 bucketStart,
		WeightedAvgPrice:          wavg,
		PolymarketA:             data.PolymarketA,
		PolymarketB:             data.PolymarketB,
		PolymarketSlug:            data.PolymarketSlug,
		BidPct:                    data.LastBidPct,
		AskPct:                    data.LastAskPct,
		IsBurst:                   false,
		OkxSpot:                   data.OkxSpotPrice,
		OkxFuture:                 data.OkxFuturePrice,
		BybitSpot:                 data.BybitSpotPrice,
		BybitFuture:               data.BybitFuturePrice,
		GateSpot:                  data.GateSpotPrice,
		GateFuture:                data.GateFuturePrice,
		BitgetSpot:                data.BitgetSpotPrice,
		BitgetFuture:              data.BitgetFuturePrice,
		HyperliquidFuture:         data.HyperliquidFuturePrice,
		BinanceSpot:               data.BinanceSpotPrice,
		BinanceFuture:             data.LastTradePrice,
		OkxFutureBidPct:           data.OkxFutureBidPct,
		OkxFutureAskPct:           data.OkxFutureAskPct,
		OkxSpotBidPct:             data.OkxSpotBidPct,
		OkxSpotAskPct:             data.OkxSpotAskPct,
		BybitFutureBidPct:         data.BybitFutureBidPct,
		BybitFutureAskPct:         data.BybitFutureAskPct,
		BybitSpotBidPct:           data.BybitSpotBidPct,
		BybitSpotAskPct:           data.BybitSpotAskPct,
		GateFutureBidPct:          data.GateFutureBidPct,
		GateFutureAskPct:          data.GateFutureAskPct,
		GateSpotBidPct:            data.GateSpotBidPct,
		GateSpotAskPct:            data.GateSpotAskPct,
		BitgetFutureBidPct:        data.BitgetFutureBidPct,
		BitgetFutureAskPct:        data.BitgetFutureAskPct,
		BitgetSpotBidPct:          data.BitgetSpotBidPct,
		BitgetSpotAskPct:          data.BitgetSpotAskPct,
		OkxFutureBid13Sum:         data.OkxFutureBid13Sum,
		OkxFutureAsk13Sum:         data.OkxFutureAsk13Sum,
		OkxSpotBid13Sum:           data.OkxSpotBid13Sum,
		OkxSpotAsk13Sum:           data.OkxSpotAsk13Sum,
		BybitFutureBid13Sum:       data.BybitFutureBid13Sum,
		BybitFutureAsk13Sum:       data.BybitFutureAsk13Sum,
		BybitSpotBid13Sum:         data.BybitSpotBid13Sum,
		BybitSpotAsk13Sum:         data.BybitSpotAsk13Sum,
		GateFutureBid13Sum:        data.GateFutureBid13Sum,
		GateFutureAsk13Sum:        data.GateFutureAsk13Sum,
		GateSpotBid13Sum:          data.GateSpotBid13Sum,
		GateSpotAsk13Sum:          data.GateSpotAsk13Sum,
		BitgetFutureBid13Sum:      data.BitgetFutureBid13Sum,
		BitgetFutureAsk13Sum:      data.BitgetFutureAsk13Sum,
		BitgetSpotBid13Sum:        data.BitgetSpotBid13Sum,
		BitgetSpotAsk13Sum:        data.BitgetSpotAsk13Sum,
		HyperliquidFutureBidPct:   data.HyperliquidFutureBidPct,
		HyperliquidFutureAskPct:   data.HyperliquidFutureAskPct,
		HyperliquidFutureBid13Sum: data.HyperliquidFutureBid13Sum,
		HyperliquidFutureAsk13Sum: data.HyperliquidFutureAsk13Sum,
	}
}

type apiIntervalRow struct {
	TsMs       int64               `json:"tsMs"`
	Burst      bool                `json:"burst"`
	AvgPrice   float64             `json:"avgPrice"`
	TradeCount int                 `json:"tradeCount"`
	BuyCount   int                 `json:"buyCount"`
	SellCount  int                 `json:"sellCount"`
	TotalSize  float64             `json:"totalSize"`
	BidPct     float64             `json:"bidPct"`
	AskPct     float64             `json:"askPct"`
	WAvgPrice  float64             `json:"wavgPrice"`
	PolymarketA float64             `json:"polymarketA"`
	PolymarketB float64             `json:"polymarketB"`
	PolymarketSlug string             `json:"polymarketSlug"`
	UniqueExchanges int              `json:"uniqueExchanges"`
	Venues     map[string]apiVenue `json:"venues"`
}

type apiVenue struct {
	Spot            float64 `json:"spot"`
	SpotCount       int     `json:"spotCount"`
	SpotBuyCount    int     `json:"spotBuyCount"`
	SpotSellCount   int     `json:"spotSellCount"`
	SpotBidPct      float64 `json:"spotBidPct,omitempty"`
	SpotAskPct      float64 `json:"spotAskPct,omitempty"`
	SpotBid13Sum    float64 `json:"spotBid13Sum,omitempty"`
	SpotAsk13Sum    float64 `json:"spotAsk13Sum,omitempty"`
	Future          float64 `json:"future"`
	FutureCount     int     `json:"futureCount"`
	FutureBuyCount  int     `json:"futureBuyCount"`
	FutureSellCount int     `json:"futureSellCount"`
	BidPct          float64 `json:"bidPct,omitempty"`
	AskPct          float64 `json:"askPct,omitempty"`
	Bid13Sum        float64 `json:"bid13Sum,omitempty"`
	Ask13Sum        float64 `json:"ask13Sum,omitempty"`
}

type apiBurst struct {
	Active           bool    `json:"active"`
	ActiveTrades     int     `json:"activeTrades"`
	Bursts5m         int     `json:"bursts5m"`
	AvgIntervalMs    int64   `json:"avgIntervalMs"`
	LastDiff         float64 `json:"lastDiff"`
	LastTrades       int     `json:"lastTrades"`
	BurstIntervals5s int     `json:"burstIntervals5s"`
}

type apiSnapshot struct {
	Symbol         string           `json:"symbol"`
	TsMs           int64            `json:"tsMs"`
	IntervalMs     int              `json:"intervalMs"`
	BinanceFutures float64          `json:"binanceFutures"`
	BidPct         float64          `json:"bidPct"`
	AskPct         float64          `json:"askPct"`
	Bid13Sum       float64          `json:"bid13Sum"`
	Ask13Sum       float64          `json:"ask13Sum"`
	WAvgPrice            float64          `json:"wavgPrice"`
	PolymarketA        float64          `json:"polymarketA"`
	PolymarketB        float64          `json:"polymarketB"`
	PolymarketSlug       string           `json:"polymarketSlug"`
	PolymarketConnected  bool             `json:"polymarketConnected"`
	PolymarketStatus     string           `json:"polymarketStatus"`
	Burst                apiBurst         `json:"burst"`
	Rows                 []apiIntervalRow `json:"rows"`
}

type apiUpdate struct {
	Symbol         string          `json:"symbol"`
	TsMs           int64           `json:"tsMs"`
	IntervalMs     int             `json:"intervalMs"`
	BinanceFutures float64         `json:"binanceFutures"`
	BidPct         float64         `json:"bidPct"`
	AskPct         float64         `json:"askPct"`
	Bid13Sum       float64         `json:"bid13Sum"`
	Ask13Sum       float64         `json:"ask13Sum"`
	WAvgPrice            float64         `json:"wavgPrice"`
	PolymarketA        float64          `json:"polymarketA"`
	PolymarketB        float64         `json:"polymarketB"`
	PolymarketSlug       string          `json:"polymarketSlug"`
	PolymarketConnected  bool            `json:"polymarketConnected"`
	PolymarketStatus     string          `json:"polymarketStatus"`
	Burst                apiBurst        `json:"burst"`
	Row                  *apiIntervalRow `json:"row,omitempty"`
}

func (e *engine) snapshot(now time.Time) apiSnapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()

	data := e.data
	bursts5m, avgInterval := data.burstStats5m(now.UnixMilli())
	lastDiff, lastTrades := data.lastBurstSummary()
	burstIntervals5s := data.exBurstCount5s(now.UnixMilli())

	rows := make([]apiIntervalRow, 0, 400)
	if data.CurrentAgg != nil {
		rows = append(rows, aggToRow(*data.CurrentAgg))
	}
	for i := 0; i < len(data.History) && len(rows) < 400; i++ {
		rows = append(rows, aggToRow(data.History[i]))
	}

	return apiSnapshot{
		Symbol:              e.symbol,
		TsMs:                now.UnixMilli(),
		IntervalMs:          10,
		BinanceFutures:      data.LastTradePrice,
		BidPct:              data.LastBidPct,
		AskPct:              data.LastAskPct,
		Bid13Sum:            data.LastBid13Sum,
		Ask13Sum:            data.LastAsk13Sum,
		WAvgPrice:           calculateWeightedAveragePrice(data),
		PolymarketA:       data.PolymarketA,
		PolymarketB:       data.PolymarketB,
		PolymarketSlug:      data.PolymarketSlug,
		PolymarketConnected: data.PolymarketConnected,
		PolymarketStatus:    data.PolymarketStatus,
		Burst: apiBurst{
			Active:           data.burstActive,
			ActiveTrades:     data.burstTradeCount,
			Bursts5m:         bursts5m,
			AvgIntervalMs:    avgInterval,
			LastDiff:         lastDiff,
			LastTrades:       lastTrades,
			BurstIntervals5s: burstIntervals5s,
		},
		Rows: rows,
	}
}

func (e *engine) update(now time.Time) apiUpdate {
	e.mu.RLock()
	defer e.mu.RUnlock()

	data := e.data
	bursts5m, avgInterval := data.burstStats5m(now.UnixMilli())
	lastDiff, lastTrades := data.lastBurstSummary()
	burstIntervals5s := data.exBurstCount5s(now.UnixMilli())

	var row *apiIntervalRow
	if data.CurrentAgg != nil {
		r := aggToRow(*data.CurrentAgg)
		row = &r
	}

	return apiUpdate{
		Symbol:              e.symbol,
		TsMs:                now.UnixMilli(),
		IntervalMs:          10,
		BinanceFutures:      data.LastTradePrice,
		BidPct:              data.LastBidPct,
		AskPct:              data.LastAskPct,
		Bid13Sum:            data.LastBid13Sum,
		Ask13Sum:            data.LastAsk13Sum,
		WAvgPrice:           calculateWeightedAveragePrice(data),
		PolymarketA:       data.PolymarketA,
		PolymarketB:       data.PolymarketB,
		PolymarketSlug:      data.PolymarketSlug,
		PolymarketConnected: data.PolymarketConnected,
		PolymarketStatus:    data.PolymarketStatus,
		Burst: apiBurst{
			Active:           data.burstActive,
			ActiveTrades:     data.burstTradeCount,
			Bursts5m:         bursts5m,
			AvgIntervalMs:    avgInterval,
			LastDiff:         lastDiff,
			LastTrades:       lastTrades,
			BurstIntervals5s: burstIntervals5s,
		},
		Row: row,
	}
}

func hasAnyVenueCount(v map[string]apiVenue) bool {
	for _, item := range v {
		if item.SpotCount > 0 || item.FutureCount > 0 {
			return true
		}
	}
	return false
}

func aggToRow(agg AggregatedData) apiIntervalRow {
	avgP := agg.BinanceFuture
	if agg.Count > 0 {
		avgP = agg.TotalPrice / float64(agg.Count)
	}

	return apiIntervalRow{
		TsMs:       agg.StartTime.UnixMilli(),
		Burst:      agg.IsBurst,
		AvgPrice:   avgP,
		TradeCount: agg.Count,
		BuyCount:   agg.BuyCount,
		SellCount:  agg.SellCount,
		TotalSize:  agg.TotalSize,
		BidPct:     agg.BidPct,
		AskPct:     agg.AskPct,
		WAvgPrice:  agg.WeightedAvgPrice,
		PolymarketA:  agg.PolymarketA,
		PolymarketB:  agg.PolymarketB,
		PolymarketSlug: agg.PolymarketSlug,
		UniqueExchanges: agg.UniqueExchanges,
		Venues: map[string]apiVenue{
			"Binance": {
				Spot:          ifElsePrice(agg.BinanceSpotCount > 0, agg.BinanceSpotTradeTotal/float64(agg.BinanceSpotCount), agg.BinanceSpot),
				SpotCount:     agg.BinanceSpotCount,
				SpotBuyCount:  agg.BinanceSpotBuyCount,
				SpotSellCount: agg.BinanceSpotSellCount,
			},
			"OKX": {
				Spot:            ifElsePrice(agg.OkxSpotCount > 0, agg.OkxSpotTradeTotal/float64(agg.OkxSpotCount), agg.OkxSpot),
				SpotCount:       agg.OkxSpotCount,
				SpotBuyCount:    agg.OkxSpotBuyCount,
				SpotSellCount:   agg.OkxSpotSellCount,
				SpotBidPct:      agg.OkxSpotBidPct,
				SpotAskPct:      agg.OkxSpotAskPct,
				SpotBid13Sum:    agg.OkxSpotBid13Sum,
				SpotAsk13Sum:    agg.OkxSpotAsk13Sum,
				Future:          ifElsePrice(agg.OkxFutureCount > 0, agg.OkxFutureTradeTotal/float64(agg.OkxFutureCount), agg.OkxFuture),
				FutureCount:     agg.OkxFutureCount,
				FutureBuyCount:  agg.OkxFutureBuyCount,
				FutureSellCount: agg.OkxFutureSellCount,
				BidPct:          agg.OkxFutureBidPct,
				AskPct:          agg.OkxFutureAskPct,
				Bid13Sum:        agg.OkxFutureBid13Sum,
				Ask13Sum:        agg.OkxFutureAsk13Sum,
			},
			"Bybit": {
				Spot:            ifElsePrice(agg.BybitSpotCount > 0, agg.BybitSpotTradeTotal/float64(agg.BybitSpotCount), agg.BybitSpot),
				SpotCount:       agg.BybitSpotCount,
				SpotBuyCount:    agg.BybitSpotBuyCount,
				SpotSellCount:   agg.BybitSpotSellCount,
				SpotBidPct:      agg.BybitSpotBidPct,
				SpotAskPct:      agg.BybitSpotAskPct,
				SpotBid13Sum:    agg.BybitSpotBid13Sum,
				SpotAsk13Sum:    agg.BybitSpotAsk13Sum,
				Future:          ifElsePrice(agg.BybitFutureCount > 0, agg.BybitFutureTradeTotal/float64(agg.BybitFutureCount), agg.BybitFuture),
				FutureCount:     agg.BybitFutureCount,
				FutureBuyCount:  agg.BybitFutureBuyCount,
				FutureSellCount: agg.BybitFutureSellCount,
				BidPct:          agg.BybitFutureBidPct,
				AskPct:          agg.BybitFutureAskPct,
				Bid13Sum:        agg.BybitFutureBid13Sum,
				Ask13Sum:        agg.BybitFutureAsk13Sum,
			},
			"Gate": {
				Spot:            ifElsePrice(agg.GateSpotCount > 0, agg.GateSpotTradeTotal/float64(agg.GateSpotCount), agg.GateSpot),
				SpotCount:       agg.GateSpotCount,
				SpotBuyCount:    agg.GateSpotBuyCount,
				SpotSellCount:   agg.GateSpotSellCount,
				SpotBidPct:      agg.GateSpotBidPct,
				SpotAskPct:      agg.GateSpotAskPct,
				SpotBid13Sum:    agg.GateSpotBid13Sum,
				SpotAsk13Sum:    agg.GateSpotAsk13Sum,
				Future:          ifElsePrice(agg.GateFutureCount > 0, agg.GateFutureTradeTotal/float64(agg.GateFutureCount), agg.GateFuture),
				FutureCount:     agg.GateFutureCount,
				FutureBuyCount:  agg.GateFutureBuyCount,
				FutureSellCount: agg.GateFutureSellCount,
				BidPct:          agg.GateFutureBidPct,
				AskPct:          agg.GateFutureAskPct,
				Bid13Sum:        agg.GateFutureBid13Sum,
				Ask13Sum:        agg.GateFutureAsk13Sum,
			},
			"Bitget": {
				Spot:            ifElsePrice(agg.BitgetSpotCount > 0, agg.BitgetSpotTradeTotal/float64(agg.BitgetSpotCount), agg.BitgetSpot),
				SpotCount:       agg.BitgetSpotCount,
				SpotBuyCount:    agg.BitgetSpotBuyCount,
				SpotSellCount:   agg.BitgetSpotSellCount,
				SpotBidPct:      agg.BitgetSpotBidPct,
				SpotAskPct:      agg.BitgetSpotAskPct,
				SpotBid13Sum:    agg.BitgetSpotBid13Sum,
				SpotAsk13Sum:    agg.BitgetSpotAsk13Sum,
				Future:          ifElsePrice(agg.BitgetFutureCount > 0, agg.BitgetFutureTradeTotal/float64(agg.BitgetFutureCount), agg.BitgetFuture),
				FutureCount:     agg.BitgetFutureCount,
				FutureBuyCount:  agg.BitgetFutureBuyCount,
				FutureSellCount: agg.BitgetFutureSellCount,
				BidPct:          agg.BitgetFutureBidPct,
				AskPct:          agg.BitgetFutureAskPct,
				Bid13Sum:        agg.BitgetFutureBid13Sum,
				Ask13Sum:        agg.BitgetFutureAsk13Sum,
			},
			"Hyperliquid": {
				Future:          ifElsePrice(agg.HyperliquidFutureCount > 0, agg.HyperliquidFutureTradeTotal/float64(agg.HyperliquidFutureCount), agg.HyperliquidFuture),
				FutureCount:     agg.HyperliquidFutureCount,
				FutureBuyCount:  agg.HyperliquidFutureBuyCount,
				FutureSellCount: agg.HyperliquidFutureSellCount,
				BidPct:          agg.HyperliquidFutureBidPct,
				AskPct:          agg.HyperliquidFutureAskPct,
				Bid13Sum:        agg.HyperliquidFutureBid13Sum,
				Ask13Sum:        agg.HyperliquidFutureAsk13Sum,
			},
		},
	}
}

func ifElsePrice(cond bool, a, b float64) float64 {
	if cond {
		return a
	}
	return b
}

type priceStream struct {
	price  float64
	weight float64
	name   string
}

func calculateWeightedAveragePrice(data *ExchangeData) float64 {
	streams := []priceStream{
		{data.LastTradePrice, 1, "Binance_Future"},
		{data.BinanceSpotPrice, 1, "Binance_Spot"},
		{data.OkxSpotPrice, 1, "OKX_Spot"},
		{data.OkxFuturePrice, 1, "OKX_Future"},
		{data.BybitSpotPrice, 1, "Bybit_Spot"},
		{data.BybitFuturePrice, 1, "Bybit_Future"},
		{data.GateSpotPrice, 1, "Gate_Spot"},
		{data.GateFuturePrice, 1, "Gate_Future"},
		{data.BitgetSpotPrice, 1, "Bitget_Spot"},
		{data.BitgetFuturePrice, 1, "Bitget_Future"},
		{data.HyperliquidFuturePrice, 1, "Hyperliquid_Future"},
	}

	// Filter to only streams with valid prices
	valid := make([]priceStream, 0, len(streams))
	for _, s := range streams {
		if s.price > 0 {
			valid = append(valid, s)
		}
	}
	if len(valid) == 0 {
		return 0
	}
	if len(valid) == 1 {
		return valid[0].price
	}

	// Sort by price to find median
	sorted := make([]priceStream, len(valid))
	copy(sorted, valid)
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && sorted[j].price < sorted[j-1].price; j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}

	median := sorted[len(sorted)/2].price

	// Exclude prices deviating more than 1% from median
	filtered := make([]priceStream, 0, len(valid))
	for _, s := range valid {
		deviation := (s.price - median) / median
		if deviation < 0 {
			deviation = -deviation
		}
		if deviation <= 0.01 {
			filtered = append(filtered, s)
		}
	}
	if len(filtered) == 0 {
		return median
	}

	var totalWeight, weightedSum float64
	for _, s := range filtered {
		totalWeight += s.weight
		weightedSum += s.price * s.weight
	}
	if totalWeight == 0 {
		return 0
	}
	return weightedSum / totalWeight
}

func (d *ExchangeData) updateBurstOnTick(nowMs int64) {
	const burstEndQuietMs int64 = 200
	const burstStatsWindowMs int64 = 5 * 60 * 1000

	if d.burstActive && (nowMs-d.burstLastMs) > burstEndQuietMs {
		d.bursts = append(d.bursts, burst{
			StartMs:    d.burstStartMs,
			EndMs:      d.burstLastMs,
			TradeCount: d.burstTradeCount,
			StartPrice: d.burstStartPrice,
			EndPrice:   d.burstEndPrice,
		})
		d.burstActive = false
		d.burstStartMs = 0
		d.burstLastMs = 0
		d.burstTradeCount = 0
		d.burstStartPrice = 0
		d.burstEndPrice = 0
	}

	cutoff := nowMs - burstStatsWindowMs
	if cutoff < 0 {
		cutoff = 0
	}
	if len(d.bursts) > 0 && d.bursts[0].EndMs < cutoff {
		next := make([]burst, 0, len(d.bursts))
		for _, b := range d.bursts {
			if b.EndMs >= cutoff {
				next = append(next, b)
			}
		}
		d.bursts = next
	}
}

func rollingUniqueExchanges(data *ExchangeData) int {
	seen := make(map[string]struct{})

	add := func(agg *AggregatedData) {
		if agg.Count > 0 {
			seen["Binance_Future"] = struct{}{}
		}
		if agg.BinanceSpotCount > 0 {
			seen["Binance_Spot"] = struct{}{}
		}
		if agg.OkxSpotCount > 0 {
			seen["OKX_Spot"] = struct{}{}
		}
		if agg.OkxFutureCount > 0 {
			seen["OKX_Future"] = struct{}{}
		}
		if agg.BybitSpotCount > 0 {
			seen["Bybit_Spot"] = struct{}{}
		}
		if agg.BybitFutureCount > 0 {
			seen["Bybit_Future"] = struct{}{}
		}
		if agg.GateSpotCount > 0 {
			seen["Gate_Spot"] = struct{}{}
		}
		if agg.GateFutureCount > 0 {
			seen["Gate_Future"] = struct{}{}
		}
		if agg.BitgetSpotCount > 0 {
			seen["Bitget_Spot"] = struct{}{}
		}
		if agg.BitgetFutureCount > 0 {
			seen["Bitget_Future"] = struct{}{}
		}
		if agg.HyperliquidFutureCount > 0 {
			seen["Hyperliquid_Future"] = struct{}{}
		}
	}

	if data.CurrentAgg != nil {
		add(data.CurrentAgg)
	}
	for i := 0; i < len(data.History) && i < 6; i++ {
		add(&data.History[i])
	}

	return len(seen)
}

func (d *ExchangeData) updateExBurstOnTick(nowMs int64) {
	exCnt := rollingUniqueExchanges(d)

	if exCnt >= 3 {
		if !d.exBurstActive {
			d.exBurstActive = true
			d.exBurstStart = nowMs
		}
		d.exBurstLast = nowMs
	} else {
		if d.exBurstActive {
			d.exBursts = append(d.exBursts, exBurst{
				StartMs: d.exBurstStart,
				EndMs:   d.exBurstLast,
			})
			d.exBurstActive = false
		}
	}

	// garbage collect bursts older than 5 seconds
	const window5s int64 = 5000
	cutoff := nowMs - window5s
	if len(d.exBursts) > 0 && d.exBursts[0].EndMs < cutoff {
		next := make([]exBurst, 0, len(d.exBursts))
		for _, b := range d.exBursts {
			if b.EndMs >= cutoff {
				next = append(next, b)
			}
		}
		d.exBursts = next
	}
}

func (d *ExchangeData) exBurstCount5s(nowMs int64) int {
	const window5s int64 = 5000
	cutoff := nowMs - window5s
	count := 0
	for _, b := range d.exBursts {
		if b.EndMs >= cutoff {
			count++
		}
	}
	if d.exBurstActive && d.exBurstStart >= cutoff {
		count++
	}
	return count
}

func (d *ExchangeData) burstStats5m(nowMs int64) (int, int64) {
	const burstStatsWindowMs int64 = 5 * 60 * 1000
	cutoff := nowMs - burstStatsWindowMs
	if cutoff < 0 {
		cutoff = 0
	}

	items := make([]burst, 0, len(d.bursts)+1)
	for _, b := range d.bursts {
		if b.EndMs >= cutoff {
			items = append(items, b)
		}
	}
	if d.burstActive && d.burstLastMs >= cutoff {
		items = append(items, burst{
			StartMs:    d.burstStartMs,
			EndMs:      d.burstLastMs,
			TradeCount: d.burstTradeCount,
			StartPrice: d.burstStartPrice,
			EndPrice:   d.burstEndPrice,
		})
	}

	if len(items) <= 1 {
		return len(items), 0
	}

	var sum int64
	var n int64
	for i := 1; i < len(items); i++ {
		a := items[i-1].EndMs
		b := items[i].EndMs
		if b > a {
			sum += (b - a)
			n++
		}
	}
	if n == 0 {
		return len(items), 0
	}
	return len(items), sum / n
}

func (d *ExchangeData) lastBurstSummary() (float64, int) {
	if len(d.bursts) == 0 {
		return 0, 0
	}
	last := d.bursts[len(d.bursts)-1]
	return last.EndPrice - last.StartPrice, last.TradeCount
}

type client struct {
	mu   sync.Mutex
	conn *websocket.Conn
}

func (c *client) write(payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	return c.conn.WriteMessage(websocket.TextMessage, payload)
}

func (c *client) close() error {
	return c.conn.Close()
}

type hub struct {
	mu    sync.Mutex
	conns map[*client]struct{}
}

func newHub() *hub {
	return &hub{conns: map[*client]struct{}{}}
}

func (h *hub) add(c *client) {
	h.mu.Lock()
	h.conns[c] = struct{}{}
	h.mu.Unlock()
}

func (h *hub) remove(c *client) {
	h.mu.Lock()
	delete(h.conns, c)
	h.mu.Unlock()
	_ = c.close()
}

func (h *hub) broadcastJSON(v any) {
	payload, err := json.Marshal(v)
	if err != nil {
		return
	}

	h.mu.Lock()
	conns := make([]*client, 0, len(h.conns))
	for c := range h.conns {
		conns = append(conns, c)
	}
	h.mu.Unlock()

	for _, c := range conns {
		if err := c.write(payload); err != nil {
			h.remove(c)
		}
	}
}

func main() {
	symbolDefault := "BTCUSDT"
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		symbolDefault = strings.ToUpper(strings.TrimSpace(os.Args[1]))
		if symbolDefault == "" {
			symbolDefault = "BTCUSDT"
		}
	}

	fsFlags := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fsFlags.String("addr", envOr("ADDR", ":8080"), "listen address")
	symbolFlag := fsFlags.String("symbol", envOr("SYMBOL", symbolDefault), "symbol, e.g. BTCUSDT")
	uiDirFlag := fsFlags.String("ui-dir", envOr("UI_DIR", ""), "static ui directory (optional, overrides embed)")
	fsFlags.Parse(os.Args[1:])

	symbol := strings.ToUpper(strings.TrimSpace(*symbolFlag))
	if symbol == "" {
		symbol = "BTCUSDT"
	}

	e := newEngine(symbol)
	updates := make(chan any, 5000)
	h := newHub()

	go runBinanceFuturesTradeStream(symbol, updates)
	go runBinanceFuturesDepthStream(symbol, updates)
	go runBinanceSpotTradeStream(symbol, updates)
	go runOKXSpotStream(symbol, updates)
	go runOKXFuturesStream(symbol, updates)
	go runBybitSpotStream(symbol, updates)
	go runBybitFuturesStream(symbol, updates)
	go runGateSpotStream(symbol, updates)
	go runGateFuturesStream(symbol, updates)
	go runBitgetSpotStream(symbol, updates)
	go runBitgetFuturesStream(symbol, updates)
	go runHyperliquidFuturesStream(symbol, updates)
	go runPolymarketStream(symbol, updates)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-updates:
				e.mu.Lock()
				switch v := msg.(type) {
				case tradeMsg:
					e.onTrade(v)
				case obMsg:
					e.onOrderbook(v)
				case extObMsg:
					e.onExtOrderbook(v)
				case extPriceMsg:
					e.onExtPrice(v)
				case extTradeMsg:
					e.onExtTrade(v)
				case polymarketStatusMsg:
					e.data.PolymarketConnected = v.Connected
					if v.Slug != "" {
						e.data.PolymarketSlug = v.Slug
					}
					e.data.PolymarketStatus = v.Status
					log.Printf("[DEBUG polymarket] %s", v.Status)
				}
				e.mu.Unlock()
			case now := <-ticker.C:
				e.mu.Lock()
				e.onTick(now)
				e.mu.Unlock()
				h.broadcastJSON(map[string]any{
					"type": "update",
					"data": e.update(now),
				})
			}
		}
	}()

	upgrader := websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c := &client{conn: conn}
		h.add(c)
		if payload, err := json.Marshal(map[string]any{
			"type": "snapshot",
			"data": e.snapshot(time.Now()),
		}); err == nil {
			_ = c.write(payload)
		}

		go func() {
			defer h.remove(c)
			for {
				_, _, err := c.conn.ReadMessage()
				if err != nil {
					return
				}
			}
		}()
	})

	if handler, ok := uiHandler(strings.TrimSpace(*uiDirFlag)); ok {
		mux.Handle("/", handler)
	} else {
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, _ = w.Write([]byte("UI not available. Build it with `make build-web` and run with `-tags embed`, or pass -ui-dir.\n"))
		})
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-sigCh:
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintf(os.Stderr, "server error: %v\n", err)
		}
	}

	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	_ = srv.Shutdown(shutdownCtx)
}

func uiHandler(uiDir string) (http.Handler, bool) {
	if uiDir != "" {
		if fi, err := os.Stat(uiDir); err == nil && fi.IsDir() {
			return spaHandler(os.DirFS(uiDir)), true
		}
	}

	if fsys, ok := embeddedUIFS(); ok {
		return spaHandler(fsys), true
	}

	for _, dir := range []string{"dist/web", "web/dist"} {
		if fi, err := os.Stat(dir); err == nil && fi.IsDir() {
			return spaHandler(os.DirFS(dir)), true
		}
	}

	return nil, false
}

func spaHandler(fsys fs.FS) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		urlPath := r.URL.Path
		clean := path.Clean("/" + urlPath)
		clean = strings.TrimPrefix(clean, "/")
		if clean == "" || clean == "." {
			clean = "index.html"
		}

		serveIndex := func() {
			serveFile(w, r, fsys, "index.html")
		}

		if clean == "index.html" {
			serveIndex()
			return
		}

		if _, err := fs.Stat(fsys, clean); err == nil {
			serveFile(w, r, fsys, clean)
			return
		}

		serveIndex()
	})
}

func serveFile(w http.ResponseWriter, r *http.Request, fsys fs.FS, name string) {
	b, err := fs.ReadFile(fsys, name)
	if err != nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	if ct := mime.TypeByExtension(path.Ext(name)); ct != "" {
		w.Header().Set("Content-Type", ct)
	}

	http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(b))
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getProxyURL() *url.URL {
	for _, envKey := range []string{"HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "SCRAPER_PROXY"} {
		if s := strings.TrimSpace(os.Getenv(envKey)); s != "" {
			if pu, err := url.Parse(s); err == nil {
				return pu
			}
		}
	}
	return nil
}

func parseFloatAny(v any) (float64, bool) {
	switch t := v.(type) {
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(t), 64)
		if err != nil {
			return 0, false
		}
		return f, true
	case float64:
		return t, true
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func runBinanceFuturesTradeStream(symbol string, ch chan<- any) {
	stream := strings.ToLower(symbol) + "@trade"
	urlStr := fmt.Sprintf("wss://fstream.binance.com/ws/%s", stream)
	proxyURL := getProxyURL()

	for {
		dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment}
		if proxyURL != nil {
			dialer.Proxy = func(*http.Request) (*url.URL, error) { return proxyURL, nil }
		}

		conn, _, err := dialer.Dial(urlStr, nil)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}

			payload := msg
			var wrapper struct {
				Stream string          `json:"stream"`
				Data   json.RawMessage `json:"data"`
			}
			if json.Unmarshal(msg, &wrapper) == nil && len(wrapper.Data) > 0 {
				payload = wrapper.Data
			}

			var trade struct {
				P         any   `json:"p"`
				Q         any   `json:"q"`
				TradeTime int64 `json:"T"`
				M         bool  `json:"m"`
			}
			if err := json.Unmarshal(payload, &trade); err != nil {
				continue
			}

			price, ok := parseFloatAny(trade.P)
			if !ok {
				continue
			}
			size, ok := parseFloatAny(trade.Q)
			if !ok {
				size = 0
			}

			buyCount, sellCount := 0, 0
			if trade.M {
				sellCount = 1
			} else {
				buyCount = 1
			}

			ts := time.Now().UnixMilli()
			ch <- tradeMsg{Price: price, Size: size, TradeCount: 1, BuyCount: buyCount, SellCount: sellCount, Ts: ts}
		}

		_ = conn.Close()
		time.Sleep(time.Second)
	}
}

func runBinanceFuturesDepthStream(symbol string, ch chan<- any) {
	stream := strings.ToLower(symbol) + "@depth20@100ms"
	urlStr := fmt.Sprintf("wss://fstream.binance.com/ws/%s", stream)
	proxyURL := getProxyURL()

	for {
		dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment}
		if proxyURL != nil {
			dialer.Proxy = func(*http.Request) (*url.URL, error) { return proxyURL, nil }
		}

		conn, _, err := dialer.Dial(urlStr, nil)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}

			var depth struct {
				Evt int64           `json:"E"`
				E   string          `json:"e"`
				B   json.RawMessage `json:"b"`
				A   json.RawMessage `json:"a"`
			}
			if json.Unmarshal(msg, &depth) != nil {
				continue
			}
			if strings.ToLower(depth.E) != "depthupdate" {
				continue
			}

			var bids [][]string
			var asks [][]string
			_ = json.Unmarshal(depth.B, &bids)
			_ = json.Unmarshal(depth.A, &asks)

			bidTotal := 0.0
			bid13Sum := 0.0
			for i, r := range bids {
				if len(r) < 2 {
					continue
				}
				sz, err := strconv.ParseFloat(r[1], 64)
				if err != nil {
					continue
				}
				bidTotal += sz
				if i < 3 {
					bid13Sum += sz
				}
			}

			askTotal := 0.0
			ask13Sum := 0.0
			for i, r := range asks {
				if len(r) < 2 {
					continue
				}
				sz, err := strconv.ParseFloat(r[1], 64)
				if err != nil {
					continue
				}
				askTotal += sz
				if i < 3 {
					ask13Sum += sz
				}
			}

			total := bidTotal + askTotal
			if total <= 0 {
				continue
			}
			bidPct := (bidTotal / total) * 100.0
			askPct := 100.0 - bidPct

			ts := time.Now().UnixMilli()
			ch <- obMsg{BidPct: bidPct, AskPct: askPct, Bid13Sum: bid13Sum, Ask13Sum: ask13Sum, Ts: ts}
		}

		_ = conn.Close()
		time.Sleep(time.Second)
	}
}

func runBinanceSpotTradeStream(symbol string, ch chan<- any) {
	stream := strings.ToLower(symbol) + "@trade"
	urlStr := fmt.Sprintf("wss://stream.binance.com:9443/ws/%s", stream)
	proxyURL := getProxyURL()

	for {
		dialer := websocket.Dialer{Proxy: http.ProxyFromEnvironment}
		if proxyURL != nil {
			dialer.Proxy = func(*http.Request) (*url.URL, error) { return proxyURL, nil }
		}

		conn, _, err := dialer.Dial(urlStr, nil)
		if err != nil {
			time.Sleep(time.Second)
			continue
		}

		for {
			_, msg, err := conn.ReadMessage()
			if err != nil {
				break
			}

			payload := msg
			var wrapper struct {
				Stream string          `json:"stream"`
				Data   json.RawMessage `json:"data"`
			}
			if json.Unmarshal(msg, &wrapper) == nil && len(wrapper.Data) > 0 {
				payload = wrapper.Data
			}

			var trade struct {
				P any  `json:"p"`
				M bool `json:"m"`
			}
			if err := json.Unmarshal(payload, &trade); err != nil {
				continue
			}

			price, ok := parseFloatAny(trade.P)
			if !ok {
				continue
			}

			buyCount, sellCount := 0, 0
			if trade.M {
				sellCount = 1
			} else {
				buyCount = 1
			}

			ts := time.Now().UnixMilli()
			ch <- extPriceMsg{Exchange: "Binance_Spot", Price: price, Ts: ts}
			ch <- extTradeMsg{Exchange: "Binance_Spot", Count: 1, BuyCount: buyCount, SellCount: sellCount, TotalPrice: price, Ts: ts}
		}

		_ = conn.Close()
		time.Sleep(time.Second)
	}
}
