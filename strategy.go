package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/solomeowl/backpack-exchange-sdk-go/backpack"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/enums"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/services"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/types"
)

// LegPhase is the lifecycle state of one bracket leg.
type LegPhase uint8

const (
	LegIdle     LegPhase = iota // no order, no position
	LegEntering                 // entry limit order pending fill
	LegActive                   // entry filled; position open
	LegExiting                  // exit limit order pending fill
)

func (p LegPhase) MarshalJSON() ([]byte, error) {
	switch p {
	case LegEntering:
		return []byte(`"entering"`), nil
	case LegActive:
		return []byte(`"active"`), nil
	case LegExiting:
		return []byte(`"exiting"`), nil
	default:
		return []byte(`"idle"`), nil
	}
}

// PositionLeg tracks one side of a bracket position.
type PositionLeg struct {
	IsLong     bool     `json:"isLong"`
	Level      int      `json:"level"`
	Phase      LegPhase `json:"phase"`
	OrderID    string   `json:"orderId"`
	EntryPrice float64  `json:"entryPrice"`
	FilledQty  float64  `json:"filledQty"`
}

// PositionGroup tracks the aggregated state of all filled legs in one direction.
type PositionGroup struct {
	IsLong          bool     `json:"isLong"`
	TotalQty        float64  `json:"totalQty"`
	AvgPrice        float64  `json:"avgPrice"`
	ExitPrice       float64  `json:"exitPrice"`
	ExitOrderID     string   `json:"exitOrderId"`
	PendingCancelID string   `json:"pendingCancelId"` // New field for V4.2 cleanup
	Phase           LegPhase `json:"phase"`
	PnlPct          float64  `json:"pnlPct"`
}

// BracketStrategy opens simultaneous long and short positions and closes
// each leg as soon as its unrealised profit covers the round-trip commission.
//
// Entry: post-only limit orders placed at mid ± spread/2.
// Exit:  limit order at mid once PnL ≥ minProfitRate.
type BracketStrategy struct {
	mu              sync.Mutex
	longs           []PositionLeg
	shorts          []PositionLeg
	longGroup       PositionGroup
	shortGroup      PositionGroup
	lastMid         float64
	wsMid           float64
	ema             float64
	emaAlpha        float64
	minProfitRate   float64
	stopLossRate    float64
	feeRate         float64 // per-side fee (entry + exit = 2 × feeRate)
	levels               int
	trendFilterRate      float64
	directionExclusivity bool
	cooldownUntil        time.Time
}

const closeCooldown = 20 * time.Second

func newBracketStrategy(minProfit, stopLoss, trendFilter float64, exclusive bool, feeRate float64, levels int) *BracketStrategy {
	if levels < 1 {
		levels = 1
	}
	if feeRate <= 0 {
		feeRate = 0.0008 // Default: Backpack Standard Maker 0.08% (Lv0)
	}
	s := &BracketStrategy{
		minProfitRate:        minProfit,
		stopLossRate:         stopLoss,
		trendFilterRate:      trendFilter,
		directionExclusivity: exclusive,
		feeRate:              feeRate,
		levels:               levels,
		emaAlpha:             2.0 / (20 + 1), // EMA-20
	}
	s.longs = make([]PositionLeg, levels)
	s.shorts = make([]PositionLeg, levels)
	for i := 0; i < levels; i++ {
		s.longs[i] = PositionLeg{IsLong: true, Level: i}
		s.shorts[i] = PositionLeg{IsLong: false, Level: i}
	}
	s.longGroup = PositionGroup{IsLong: true}
	s.shortGroup = PositionGroup{IsLong: false}
	return s
}

// State returns a snapshot of current legs and the last mid price.
func (s *BracketStrategy) State() ([]PositionLeg, []PositionLeg, PositionGroup, PositionGroup, float64, float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ln := make([]PositionLeg, len(s.longs))
	sh := make([]PositionLeg, len(s.shorts))
	copy(ln, s.longs)
	copy(sh, s.shorts)
	return ln, sh, s.longGroup, s.shortGroup, s.wsMid, s.ema
}

func (s *BracketStrategy) Reset(
	ctx context.Context,
	client *backpack.Client,
	symbol string,
) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i := 0; i < s.levels; i++ {
		if s.longs[i].OrderID != "" {
			doCancel(ctx, client, symbol, s.longs[i].OrderID, fmt.Sprintf("long-%d", i))
		}
		if s.shorts[i].OrderID != "" {
			doCancel(ctx, client, symbol, s.shorts[i].OrderID, fmt.Sprintf("short-%d", i))
		}
		s.longs[i] = PositionLeg{IsLong: true, Level: i}
		s.shorts[i] = PositionLeg{IsLong: false, Level: i}
	}
	if s.longGroup.ExitOrderID != "" {
		doCancel(ctx, client, symbol, s.longGroup.ExitOrderID, "long-exit")
	}
	if s.shortGroup.ExitOrderID != "" {
		doCancel(ctx, client, symbol, s.shortGroup.ExitOrderID, "short-exit")
	}
	s.longGroup = PositionGroup{IsLong: true}
	s.shortGroup = PositionGroup{IsLong: false}
	s.lastMid = 0
	s.wsMid = 0
	s.ema = 0
}

func (s *BracketStrategy) UpdateMid(price float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wsMid = price
	// Rolling EMA
	if s.ema == 0 {
		s.ema = price
	} else {
		s.ema = (price-s.ema)*s.emaAlpha + s.ema
	}
}

// Tick runs one strategy iteration. Thread-safe and atomic.
func (s *BracketStrategy) Tick(
	ctx context.Context,
	client *backpack.Client,
	cfg Config,
	tickSize float64,
	stepSize float64,
	addEvent func(string, string),
) error {
	s.mu.Lock()
	mid := s.wsMid
	ema := s.ema
	s.mu.Unlock()

	if mid == 0 {
		var err error
		mid, err = getMid(ctx, client, cfg.Symbol)
		if err != nil {
			return fmt.Errorf("get mid price: %w", err)
		}
	}

	trend := "neutral"
	if ema > 0 {
		s.mu.Lock()
		filter := s.trendFilterRate
		s.mu.Unlock()

		if filter > 0 {
			if mid > ema*(1+filter) {
				trend = "up"
			} else if mid < ema*(1-filter) {
				trend = "down"
			}
		} else {
			// Legacy fallback or 0 filter
			if mid > ema*1.001 {
				trend = "up"
			} else if mid < ema*0.999 {
				trend = "down"
			}
		}
	}

	// 1. Group Exits Check (REST)
	s.atomicSyncGroup(ctx, client, cfg.Symbol, true, addEvent)
	s.atomicSyncGroup(ctx, client, cfg.Symbol, false, addEvent)

	// 2. Per-Leg Processing (REST Sync + Entry Management)
	for i := 0; i < s.levels; i++ {
		s.atomicProcessLeg(ctx, client, cfg, i, true, mid, tickSize, stepSize, trend, addEvent)
		s.atomicProcessLeg(ctx, client, cfg, i, false, mid, tickSize, stepSize, trend, addEvent)
	}

	// 3. Post-Processing (SL / TP Logic)
	s.mu.Lock()
	lGroup := s.longGroup
	sGroup := s.shortGroup
	s.mu.Unlock()

	// Manage Group Exits (TP / SL) - These already handle their own placement logic
	lGroup = s.manageGroup(ctx, client, cfg, mid, tickSize, stepSize, lGroup, addEvent)
	sGroup = s.manageGroup(ctx, client, cfg, mid, tickSize, stepSize, sGroup, addEvent)

	s.mu.Lock()
	s.longGroup = lGroup
	s.shortGroup = sGroup
	s.mu.Unlock()

	return nil
}

func (s *BracketStrategy) atomicSyncGroup(ctx context.Context, client *backpack.Client, symbol string, isLong bool, addEvent func(string, string)) {
	s.mu.Lock()
	var group *PositionGroup
	if isLong {
		group = &s.longGroup
	} else {
		group = &s.shortGroup
	}
	g := *group // Copy for REST call
	s.mu.Unlock()

	if g.ExitOrderID == "" && g.Phase != LegIdle {
		return // Nothing to sync
	}

	// If closed by WS, we might need to reset legs
	if g.Phase == LegIdle {
		s.mu.Lock()
		if isLong {
			for i := 0; i < s.levels; i++ {
				if s.longs[i].Phase == LegActive {
					s.longs[i] = PositionLeg{IsLong: true, Level: i}
				}
			}
		} else {
			for i := 0; i < s.levels; i++ {
				if s.shorts[i].Phase == LegActive {
					s.shorts[i] = PositionLeg{IsLong: false, Level: i}
				}
			}
		}
		s.mu.Unlock()
		return
	}

	// REST SYNC for Exit Order
	newG := s.syncGroupExit(ctx, client, symbol, g, addEvent)

	s.mu.Lock()
	// Only update if ExitOrderID hasn't changed (prevent WS collision)
	if isLong && s.longGroup.ExitOrderID == g.ExitOrderID {
		s.longGroup = newG
	} else if !isLong && s.shortGroup.ExitOrderID == g.ExitOrderID {
		s.shortGroup = newG
	}
	s.mu.Unlock()
}

func (s *BracketStrategy) atomicProcessLeg(
	ctx context.Context,
	client *backpack.Client,
	cfg Config,
	level int,
	isLong bool,
	mid float64,
	tickSize, stepSize float64,
	trend string,
	addEvent func(string, string),
) {
	s.mu.Lock()
	var leg PositionLeg
	var group PositionGroup
	if isLong {
		leg = s.longs[level]
		group = s.longGroup
	} else {
		leg = s.shorts[level]
		group = s.shortGroup
	}
	s.mu.Unlock()

	// 1. REST Sync for Entering Legs
	if leg.Phase == LegEntering {
		newLeg, newGroup := s.syncEntryLeg(ctx, client, cfg.Symbol, leg, group, addEvent)
		s.mu.Lock()
		// Atomic check: OrderID must still match
		if isLong && s.longs[level].OrderID == leg.OrderID {
			s.longs[level] = newLeg
			s.longGroup = newGroup
		} else if !isLong && s.shorts[level].OrderID == leg.OrderID {
			s.shorts[level] = newLeg
			s.shortGroup = newGroup
		}
		s.mu.Unlock()
		return
	}

	// 2. Tick Entry for Idle Legs
	if leg.Phase == LegIdle {
		var otherGroup PositionGroup
		if isLong {
			otherGroup = s.shortGroup
		} else {
			otherGroup = s.longGroup
		}
		
		levelSpread := cfg.Spread * float64(level+1)
		newLeg := s.tickEntry(ctx, client, cfg, mid, levelSpread, tickSize, stepSize, trend, leg, otherGroup, addEvent)
		s.mu.Lock()
		if isLong && s.longs[level].Phase == LegIdle {
			s.longs[level] = newLeg
		} else if !isLong && s.shorts[level].Phase == LegIdle {
			s.shorts[level] = newLeg
		}
		s.mu.Unlock()
	}
}

func (s *BracketStrategy) tickEntry(
	ctx context.Context,
	client *backpack.Client,
	cfg Config,
	mid float64,
	spread float64,
	tickSize float64,
	stepSize float64,
	trend string,
	leg PositionLeg,
	otherGroup PositionGroup,
	addEvent func(string, string),
) PositionLeg {
	if leg.Phase != LegIdle {
		return leg
	}
	// P1: Cooldown Guard - don't open new positions immediately after close
	s.mu.Lock()
	inCooldown := time.Now().Before(s.cooldownUntil)
	s.mu.Unlock()
	if inCooldown {
		return leg
	}
	// Trend Guard: skip entry if against trend
	if (leg.IsLong && trend == "down") || (!leg.IsLong && trend == "up") {
		return leg
	}

	// Direction Exclusivity: skip Level 0 entry if other side is already in drawdown (levels filled)
	if s.directionExclusivity && leg.Level == 0 {
		if otherGroup.TotalQty > 0 {
			// Optional: Allow Level 0 dual open, but block if other side has already started grid-loading (level > 0 filled)
			// But the simplest is: if other has position, don't open this.
			return leg
		}
	}
	half := spread / 2
	entryPrice := mid * (1 + half)
	if leg.IsLong {
		entryPrice = mid * (1 - half)
	}
	return s.placeLegEntry(ctx, client, cfg, tickSize, stepSize, roundTo(entryPrice, tickSize), leg, addEvent)
}

func (s *BracketStrategy) syncGroupExit(
	ctx context.Context,
	client *backpack.Client,
	symbol string,
	group PositionGroup,
	addEvent func(string, string),
) PositionGroup {
	if group.ExitOrderID == "" {
		return group
	}
	label := legLabel(group.IsLong)
	mid := s.wsMid

	order, err := client.Orders.GetOrder(ctx, types.GetOrderParams{Symbol: symbol, OrderID: group.ExitOrderID})
	if err != nil {
		// Watchdog for Exit: If mid is past our ExitPrice significantly, assume closed or dead
		oversight := false
		if group.IsLong && mid > group.ExitPrice*1.005 { // 0.5% past exit target
			oversight = true
		} else if !group.IsLong && mid < group.ExitPrice*0.995 {
			oversight = true
		}
		if oversight {
			msg := fmt.Sprintf("%s DCA Exit: API error but price %.4f moved past target %.4f. Assuming closed.",
				label, mid, group.ExitPrice)
			slog.Warn(msg)
			addEvent("warn", msg)
			return PositionGroup{IsLong: group.IsLong}
		}
		return group
	}

	if order.Status == enums.OrderStatusFilled {
		msg := fmt.Sprintf("%s DCA Position CLOSED at market/limit", label)
		slog.Info(msg)
		addEvent("info", msg)
		// P1: Start cooldown to prevent immediate re-entry
		s.mu.Lock()
		s.cooldownUntil = time.Now().Add(closeCooldown)
		s.mu.Unlock()
		return PositionGroup{IsLong: group.IsLong} // Reset to Idle
	}

	if order.Status == enums.OrderStatusCancelled || order.Status == enums.OrderStatusExpired {
		// If it was cancelled but we are still in Exiting phase, we might need to retry
		if group.Phase == LegExiting {
			group.ExitOrderID = ""
			group.Phase = LegActive
		}
	} else {
		// Watchdog for "Open" exit but ignored price
		oversight := false
		if group.IsLong && mid > group.ExitPrice*1.005 {
			oversight = true
		} else if !group.IsLong && mid < group.ExitPrice*0.995 {
			oversight = true
		}
		if oversight {
			msg := fmt.Sprintf("%s DCA Exit: Price %.4f moved past target %.4f without fill. Force resetting.",
				label, mid, group.ExitPrice)
			slog.Warn(msg)
			addEvent("warn", msg)
			doCancel(ctx, client, symbol, group.ExitOrderID, label+"-zombie-exit")
			return PositionGroup{IsLong: group.IsLong}
		}
	}

	return group
}

func (s *BracketStrategy) syncEntryLeg(
	ctx context.Context,
	client *backpack.Client,
	symbol string,
	leg PositionLeg,
	group PositionGroup,
	addEvent func(string, string),
) (PositionLeg, PositionGroup) {
	if leg.OrderID == "" || leg.Phase != LegEntering {
		return leg, group
	}

	label := legLabel(leg.IsLong)
	mid := s.wsMid

	order, err := client.Orders.GetOrder(ctx, types.GetOrderParams{Symbol: symbol, OrderID: leg.OrderID})
	if err != nil {
		// Watchdog: If API fails AND price is already past our entry significantly, assume zombie and reset
		oversight := false
		if leg.IsLong && mid < leg.EntryPrice*0.995 { // 0.5% buffer
			oversight = true
		} else if !leg.IsLong && mid > leg.EntryPrice*1.005 {
			oversight = true
		}

		if oversight {
			msg := fmt.Sprintf("%s level %d: API error or ghost order. Price %.4f moved past entry %.4f. Resetting.",
				label, leg.Level+1, mid, leg.EntryPrice)
			slog.Warn(msg)
			addEvent("warn", msg)
			return PositionLeg{IsLong: leg.IsLong, Level: leg.Level}, group
		}
		return leg, group
	}

	if order.Status == enums.OrderStatusFilled {
		filledPrice, _ := strconv.ParseFloat(order.Price, 64)
		filledQty, _ := strconv.ParseFloat(order.Quantity, 64)

		if filledPrice == 0 {
			filledPrice = leg.EntryPrice
		}

		// Update Group Stats (Weighted Average)
		oldVal := group.AvgPrice * group.TotalQty
		newVal := filledPrice * filledQty
		group.TotalQty += filledQty
		group.AvgPrice = (oldVal + newVal) / group.TotalQty
		group.Phase = LegActive

		leg.Phase = LegActive
		leg.OrderID = ""
		leg.FilledQty = filledQty
		leg.EntryPrice = filledPrice

		// P0 #2: If we had an exit order, MUST cancel AND queue pending cancel
		// to prevent TP drift caused by REST polling finding fills after WS
		if group.ExitOrderID != "" {
			doCancel(ctx, client, symbol, group.ExitOrderID, label+"-exit-update")
			group.PendingCancelID = "" // already cancelled above, clear pending queue
			group.ExitOrderID = ""
		}

		msg := fmt.Sprintf("%s level %d filled at %.4f. New Avg: %.4f, Total: %.4f",
			label, leg.Level+1, filledPrice, group.AvgPrice, group.TotalQty)
		slog.Info(msg)
		addEvent("info", msg)
	} else if order.Status == enums.OrderStatusCancelled || order.Status == enums.OrderStatusExpired {
		addEvent("warn", fmt.Sprintf("%s level %d order %s", label, leg.Level+1, order.Status))
		return PositionLeg{IsLong: leg.IsLong, Level: leg.Level}, group
	} else {
		// Watchdog for "Open" but ignored orders
		oversight := false
		if leg.IsLong && mid < leg.EntryPrice*0.995 {
			oversight = true
		} else if !leg.IsLong && mid > leg.EntryPrice*1.005 {
			oversight = true
		}
		if oversight {
			msg := fmt.Sprintf("%s level %d: Price %.4f moved past entry %.4f without fill. Force cancelling.",
				label, leg.Level+1, mid, leg.EntryPrice)
			slog.Warn(msg)
			addEvent("warn", msg)
			doCancel(ctx, client, symbol, leg.OrderID, label+"-zombie-cancel")
			return PositionLeg{IsLong: leg.IsLong, Level: leg.Level}, group
		}
	}

	return leg, group
}

func (s *BracketStrategy) manageGroup(
	ctx context.Context,
	client *backpack.Client,
	cfg Config,
	mid float64,
	tickSize float64,
	stepSize float64,
	group PositionGroup,
	addEvent func(string, string),
) PositionGroup {
	if group.TotalQty <= 0 {
		return group
	}

	// Calculate Gross PnL and Net PnL (after fees)
	grossPnl := (mid - group.AvgPrice) / group.AvgPrice
	if !group.IsLong {
		grossPnl = (group.AvgPrice - mid) / group.AvgPrice
	}
	// Net PnL = Gross - entry fee - exit fee (2 sides per level, but we track as per-group)
	netPnl := grossPnl - 2*s.feeRate
	group.PnlPct = netPnl * 100

	label := legLabel(group.IsLong)

	// 0. Cleanup Pending Cancellations (V4.2 fix for Ghost Orders)
	if group.PendingCancelID != "" {
		doCancel(ctx, client, cfg.Symbol, group.PendingCancelID, label+"-stale-exit-cleanup")
		group.PendingCancelID = ""
	}

	// 1. Stop Loss Check (use gross pnl to trigger SL consistently)
	if grossPnl <= -s.stopLossRate {
		msg := fmt.Sprintf("%s DCA SL triggered: net %.4f%% (gross %.4f%%) ≤ -%.4f%%. EXITING MARKET.",
			label, netPnl*100, grossPnl*100, s.stopLossRate*100)
		slog.Warn(msg)
		addEvent("warn", msg)
		return s.placeGroupExit(ctx, client, cfg, tickSize, stepSize, group, 0, true, addEvent)
	}

	// 2. Take Profit: price must ensure net profit >= minProfitRate AFTER fees
	// Formula: TP = avgPrice × (1 + minProfitRate + 2 × feeRate)
	targetTP := group.AvgPrice * (1 + s.minProfitRate + 2*s.feeRate)
	if !group.IsLong {
		targetTP = group.AvgPrice * (1 - s.minProfitRate - 2*s.feeRate)
	}
	group.ExitPrice = roundTo(targetTP, tickSize)

	// Only place/update TP order if we don't have one or if we are in profit range
	// In DCA Merge, we usually keep the TP order on the books.
	if group.ExitOrderID == "" && group.Phase == LegActive {
		return s.placeGroupExit(ctx, client, cfg, tickSize, stepSize, group, group.ExitPrice, false, addEvent)
	}

	return group
}

func (s *BracketStrategy) placeGroupExit(
	ctx context.Context,
	client *backpack.Client,
	cfg Config,
	tickSize float64,
	stepSize float64,
	group PositionGroup,
	price float64,
	isMarket bool,
	addEvent func(string, string),
) PositionGroup {
	side := enums.SideAsk
	if !group.IsLong {
		side = enums.SideBid
	}

	orderType := enums.OrderTypeLimit
	priceStr := formatPrice(price, tickSize)
	if isMarket {
		orderType = enums.OrderTypeMarket
		priceStr = ""
	}

	qtyStr := formatQuantity(group.TotalQty, stepSize)
	order, err := client.Orders.ExecuteOrder(ctx, types.ExecuteOrderParams{
		Symbol:    cfg.Symbol,
		Side:      side,
		OrderType: orderType,
		Price:     priceStr,
		Quantity:  qtyStr,
	})

	if err != nil {
		slog.Error("group exit failed", "err", err)
		addEvent("error", "group exit error: "+err.Error())
		return group
	}

	group.ExitOrderID = order.ID
	group.Phase = LegExiting
	if isMarket {
		group.Phase = LegIdle // Market usually fills instantly
		group.TotalQty = 0
	}
	return group
}

func (s *BracketStrategy) placeLegEntry(
	ctx context.Context,
	client *backpack.Client,
	cfg Config,
	tickSize float64,
	stepSize float64,
	entryPrice float64,
	leg PositionLeg,
	addEvent func(string, string),
) PositionLeg {
	isLong := leg.IsLong
	label := legLabel(isLong)
	qty := cfg.OrderSize

	var pct float64
	// ── resolve dynamic quantity ─────────────────────────────────────────────
	if strings.HasSuffix(qty, "%") {
		pctStr := strings.TrimSuffix(qty, "%")
		pct, _ = strconv.ParseFloat(pctStr, 64)
	}

	if pct > 0 {
		pct = pct / float64(s.levels) // Split by levels
		balances, err := client.Capital.GetBalances(ctx)
		if err != nil {
			slog.Error("failed to get balances", "err", err)
			return leg
		}
		parts := strings.Split(cfg.Symbol, "_")
		baseAsset := "SOL"
		quoteAsset := "USDC"
		if len(parts) > 1 {
			baseAsset = parts[0]
			quoteAsset = parts[1]
		}

		// P0 #1: Longs use USDC (quote), Shorts use SOL (base)
		avail := 0.0
		if isLong {
			if b, ok := balances[quoteAsset]; ok {
				avail, _ = strconv.ParseFloat(b.Available, 64)
			}
			amt := avail * (pct / 100)
			qty = formatQuantity(amt/entryPrice, stepSize)
		} else {
			// For shorts: use base asset (SOL) directly, no price division needed
			if b, ok := balances[baseAsset]; ok {
				avail, _ = strconv.ParseFloat(b.Available, 64)
			}
			qty = formatQuantity(avail*(pct/100), stepSize)
		}
	} else {
		val, _ := strconv.ParseFloat(qty, 64)
		qty = formatQuantity(val/float64(s.levels), stepSize)
	}

	side := enums.SideAsk
	if isLong {
		side = enums.SideBid
	}
	postOnly := true
	order, err := client.Orders.ExecuteOrder(ctx, types.ExecuteOrderParams{
		Symbol:      cfg.Symbol,
		Side:        side,
		OrderType:   enums.OrderTypeLimit,
		Price:       formatPrice(entryPrice, tickSize),
		Quantity:    qty,
		TimeInForce: enums.TimeInForceGTC,
		PostOnly:    &postOnly,
	})
	if err != nil {
		slog.Error("place entry failed", "side", label, "price", entryPrice, "err", err)
		addEvent("error", fmt.Sprintf("%s-%d entry %.4f: %v", label, leg.Level, entryPrice, err))
		return leg
	}
	slog.Info("entry placed", "side", label, "level", leg.Level, "price", order.Price)
	addEvent("info", fmt.Sprintf("%s-%d entry placed @%s", label, leg.Level, order.Price))
	leg.Phase = LegEntering
	leg.OrderID = order.ID
	leg.EntryPrice = entryPrice
	return leg
}


// ── exchange helpers ──────────────────────────────────────────────────────────

func getMid(
	ctx context.Context,
	client *backpack.Client,
	symbol string,
) (float64, error) {
	book, err := client.Markets.GetDepth(ctx, services.GetDepthParams{
		Symbol: symbol,
		Limit:  enums.DepthLimit5,
	})
	if err != nil {
		return 0, err
	}
	if len(book.Bids) == 0 || len(book.Asks) == 0 {
		return 0, fmt.Errorf("order book empty for %s", symbol)
	}
	bid, err := strconv.ParseFloat(book.Bids[0][0], 64)
	if err != nil {
		return 0, err
	}
	ask, err := strconv.ParseFloat(book.Asks[0][0], 64)
	if err != nil {
		return 0, err
	}
	return (bid + ask) / 2, nil
}

func doCancel(
	ctx context.Context,
	client *backpack.Client,
	symbol string,
	id string,
	label string,
) {
	if id == "" {
		return
	}
	if _, err := client.Orders.CancelOrder(ctx, types.CancelOrderParams{Symbol: symbol, OrderID: id}); err != nil {
		slog.Debug("cancel skipped", "side", label, "id", id, "err", err)
	} else {
		slog.Debug("cancelled", "side", label, "id", id)
	}
}

// ── math helpers ──────────────────────────────────────────────────────────────

func roundTo(
	v float64,
	tick float64,
) float64 {
	if tick <= 0 {
		return v
	}
	return math.Round(v/tick) * tick
}

func formatPrice(
	price float64,
	tick float64,
) string {
	decimals := 0
	t := tick
	for t < 1 && decimals < 10 {
		decimals++
		t *= 10
	}
	return strconv.FormatFloat(price, 'f', decimals, 64)
}

func formatQuantity(
	qty float64,
	step float64,
) string {
	if step <= 0 {
		return strconv.FormatFloat(qty, 'f', 4, 64)
	}
	v := math.Floor(qty/step) * step
	decimals := 0
	s := step
	for s < 1 && decimals < 10 {
		decimals++
		s *= 10
	}
	return strconv.FormatFloat(v, 'f', decimals, 64)
}

func legLabel(isLong bool) string {
	if isLong {
		return "long"
	}
	return "short"
}
func (s *BracketStrategy) HandleOrderUpdate(
	orderID string,
	symbol string,
	status enums.OrderStatus,
	price float64,
	qty float64,
	addEvent func(string, string),
) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Check Long Entry Legs
	for i := 0; i < s.levels; i++ {
		if s.longs[i].OrderID == orderID {
			if status == enums.OrderStatusFilled {
				s.processLegFill(true, i, price, qty, addEvent)
			} else if status == enums.OrderStatusCancelled || status == enums.OrderStatusExpired {
				s.longs[i] = PositionLeg{IsLong: true, Level: i}
				addEvent("warn", fmt.Sprintf("long-%d order %s (WS)", i, status))
			}
			return
		}
	}

	// 2. Check Short Entry Legs
	for i := 0; i < s.levels; i++ {
		if s.shorts[i].OrderID == orderID {
			if status == enums.OrderStatusFilled {
				s.processLegFill(false, i, price, qty, addEvent)
			} else if status == enums.OrderStatusCancelled || status == enums.OrderStatusExpired {
				s.shorts[i] = PositionLeg{IsLong: false, Level: i}
				addEvent("warn", fmt.Sprintf("short-%d order %s (WS)", i, status))
			}
			return
		}
	}

	// 3. Check DCA Exit Orders
	if s.longGroup.ExitOrderID == orderID {
		if status == enums.OrderStatusFilled {
			addEvent("info", "long DCA Exit filled (WS)")
			s.longGroup = PositionGroup{IsLong: true}
		} else if status == enums.OrderStatusCancelled || status == enums.OrderStatusExpired {
			s.longGroup.ExitOrderID = ""
			s.longGroup.Phase = LegActive
		}
	} else if s.shortGroup.ExitOrderID == orderID {
		if status == enums.OrderStatusFilled {
			addEvent("info", "short DCA Exit filled (WS)")
			s.shortGroup = PositionGroup{IsLong: false}
		} else if status == enums.OrderStatusCancelled || status == enums.OrderStatusExpired {
			s.shortGroup.ExitOrderID = ""
			s.shortGroup.Phase = LegActive
		}
	}
}

func (s *BracketStrategy) processLegFill(isLong bool, level int, price, qty float64, addEvent func(string, string)) {
	label := legLabel(isLong)
	var leg *PositionLeg
	var group *PositionGroup

	if isLong {
		leg = &s.longs[level]
		group = &s.longGroup
	} else {
		leg = &s.shorts[level]
		group = &s.shortGroup
	}

	if price == 0 {
		price = leg.EntryPrice
	}

	// Update Group Stats
	oldVal := group.AvgPrice * group.TotalQty
	newVal := price * qty
	group.TotalQty += qty
	group.AvgPrice = (oldVal + newVal) / group.TotalQty
	group.Phase = LegActive

	leg.Phase = LegActive
	leg.OrderID = ""
	leg.FilledQty = qty
	leg.EntryPrice = price

	// Invalidate the exit order so Tick replaces it at the new average
	if group.ExitOrderID != "" {
		// New for V4.2: Move to pending cancel queue instead of just clearing
		group.PendingCancelID = group.ExitOrderID
		group.ExitOrderID = ""
	}

	msg := fmt.Sprintf("%s level %d filled (WS) @ %.4f. New Avg: %.4f",
		label, level+1, price, group.AvgPrice)
	slog.Info(msg)
	addEvent("info", msg)
}
