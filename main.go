package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/solomeowl/backpack-exchange-sdk-go/backpack"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/enums"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/services"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/types"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/websocket"
)

const maxEvents = 100

// Event is a timestamped log entry kept in the bot's ring buffer.
type Event struct {
	Time    string `json:"time"`
	Level   string `json:"level"` // "info" | "warn" | "error"
	Message string `json:"message"`
}

// Config holds all tunable trading parameters.
type Config struct {
	Symbol          string
	Spread          float64 // entry offset from mid, applied to each side
	OrderSize       string
	RefreshInterval time.Duration
	MinProfitRate   float64 // minimum profit fraction to trigger exit (e.g. 0.002 = 0.2%)
	StopLossRate    float64 // minimum loss fraction to trigger exit (e.g. 0.02 = 2%)
	FeeRate         float64 // per-side taker/maker fee (e.g. 0.0002 = 0.02%)
	GridLevels           int     // number of grid levels
	TrendFilterRate      float64 // deviation from EMA to block counter-trend entry
	DirectionExclusivity bool    // if true, only one direction can be in 'drawdown' (levels > 0)
}

// Bot is the bracket-strategy state machine.
type Bot struct {
	mu        sync.RWMutex
	apiKey    string
	secretKey string
	client    *backpack.Client
	running   bool
	cfg       Config
	tickSize  float64
	stepSize  float64
	wsClient  *websocket.Client
	strategy  *BracketStrategy

	updatedAt time.Time
	events    []Event
	trigger   chan struct{}
}

// ── .env loader ───────────────────────────────────────────────────────────────

func loadDotEnv() {
	exe, err := os.Executable()
	if err != nil {
		return
	}
	path := filepath.Join(filepath.Dir(exe), ".env")
	f, err := os.Open(path)
	if err != nil {
		return // .env is optional
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		if len(val) >= 2 {
			if (val[0] == '"' && val[len(val)-1] == '"') ||
				(val[0] == '\'' && val[len(val)-1] == '\'') {
				val = val[1 : len(val)-1]
			}
		}
		if os.Getenv(key) == "" {
			_ = os.Setenv(key, val)
		}
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

func envOr(
	key string,
	def string,
) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envFloat(
	key string,
	def float64,
) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func envDuration(
	key string,
	def time.Duration,
) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

// ── main ──────────────────────────────────────────────────────────────────────

func main() {
	loadDotEnv()

	apiKey := flag.String("api-key", envOr("BP_API_KEY", ""), "Backpack API key (env: BP_API_KEY)")
	secretKey := flag.String("secret-key", envOr("BP_SECRET_KEY", ""), "Backpack secret key (env: BP_SECRET_KEY)")
	symbol := flag.String("symbol", envOr("BP_SYMBOL", "SOL_USDC"), "Trading pair symbol (env: BP_SYMBOL)")
	spread := flag.Float64("spread", envFloat("BP_SPREAD", 0.002), "Entry offset from mid, each side (env: BP_SPREAD)")
	size := flag.String("size", envOr("BP_ORDER_SIZE", "0.1"), "Order quantity (env: BP_ORDER_SIZE)")
	interval := flag.Duration("interval", envDuration("BP_REFRESH_INTERVAL", 10*time.Second), "Refresh interval (env: BP_REFRESH_INTERVAL)")
	minProfit := flag.Float64("min-profit", envFloat("BP_MIN_PROFIT", 0.002), "Min profit fraction to close a leg (env: BP_MIN_PROFIT)")
	stopLoss := flag.Float64("stop-loss", envFloat("BP_STOP_LOSS", 0.02), "Stop loss fraction to close a leg (env: BP_STOP_LOSS)")
	levels := flag.Int("levels", int(envFloat("BP_GRID_LEVELS", 3)), "Number of grid levels (env: BP_GRID_LEVELS)")
	trendFilter := flag.Float64("trend-filter", envFloat("BP_TREND_FILTER", 0.005), "Trend filter rate (env: BP_TREND_FILTER)")
	exclusive := flag.Bool("exclusive", os.Getenv("BP_EXCLUSIVE") == "true", "Direction exclusivity (env: BP_EXCLUSIVE)")
	addr := flag.String("addr", envOr("BP_ADDR", "127.0.0.1:8080"), "Dashboard listen address (env: BP_ADDR)")
	debug := flag.Bool("debug", false, "Enable SDK debug logging")
	flag.Parse()

	logLevel := slog.LevelInfo
	if *debug {
		logLevel = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel})))

	bot := &Bot{
		trigger: make(chan struct{}, 1),
			cfg: Config{
				Symbol:               *symbol,
				Spread:               *spread,
				OrderSize:            *size,
				RefreshInterval:      *interval,
				MinProfitRate:        *minProfit,
				StopLossRate:         *stopLoss,
				FeeRate:              0.0008, // Default, can be updated via API
				GridLevels:           *levels,
				TrendFilterRate:      *trendFilter,
				DirectionExclusivity: *exclusive,
			},
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if *apiKey != "" && *secretKey != "" {
		if err := bot.applyConfig(ctx, ConfigRequest{
			APIKey:        *apiKey,
			SecretKey:     *secretKey,
			Symbol:        *symbol,
			Spread:        *spread,
			OrderSize:     *size,
			MinProfitRate: *minProfit,
			StopLossRate:  *stopLoss,
			GridLevels:    *levels,
		}); err != nil {
			slog.Error("initial config failed", "err", err)
			os.Exit(1)
		}
	} else {
		slog.Info("no credentials supplied – configure via the dashboard", "url", "http://"+*addr)
	}

	bot.startServer(*addr)
	slog.Info("bot running", "symbol", bot.cfg.Symbol, "dashboard", "http://"+*addr)
	bot.run(ctx)
}

// ── applyConfig ───────────────────────────────────────────────────────────────

// applyConfig validates credentials and symbol, resets any open positions, then
// atomically installs a fresh strategy. Safe to call from any goroutine.
func (b *Bot) applyConfig(
	ctx context.Context,
	req ConfigRequest,
) error {
	b.mu.RLock()
	oldClient := b.client
	oldWS := b.wsClient
	oldStrategy := b.strategy
	oldSymbol := b.cfg.Symbol
	curSecret := b.secretKey
	b.mu.RUnlock()

	secret := req.SecretKey
	if secret == "" {
		secret = curSecret
	}
	if secret == "" {
		return fmt.Errorf("secret key is required")
	}
	if req.APIKey == "" {
		return fmt.Errorf("API key is required")
	}

	newClient, err := backpack.NewClient(
		backpack.WithCredentials(req.APIKey, secret),
	)
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}

	market, err := newClient.Markets.GetMarket(ctx, req.Symbol)
	if err != nil {
		return fmt.Errorf("invalid symbol %q: %w", req.Symbol, err)
	}
	tickSize, err := strconv.ParseFloat(market.Filters.Price.TickSize, 64)
	if err != nil {
		return fmt.Errorf("parse tick_size: %w", err)
	}
	stepSize, err := strconv.ParseFloat(market.Filters.Quantity.StepSize, 64)
	if err != nil {
		return fmt.Errorf("parse step_size: %w", err)
	}

	// Cancel any open orders/positions with the old client before switching.
	if oldClient != nil && oldStrategy != nil {
		oldStrategy.Reset(ctx, oldClient, oldSymbol)
	}

	// New for V4.2: Mandatory cleanup on initial start to prevent leaks
	if oldClient == nil {
		slog.Info("initial start: clearing all open orders for symbol", "symbol", req.Symbol)
		if _, err := newClient.Orders.CancelAllOrders(ctx, types.CancelAllOrdersParams{Symbol: req.Symbol}); err != nil {
			slog.Warn("initial cleanup failed (ignoring)", "err", err)
		}
	}
	if oldWS != nil {
		_ = oldWS.Close()
	}

	levels := req.GridLevels
	if levels < 1 {
		levels = 3 // Default V2
	}
	newStrategy := newBracketStrategy(req.MinProfitRate, req.StopLossRate, req.TrendFilterRate, req.DirectionExclusivity, req.FeeRate, levels)

	// Setup WebSocket
	newWS, err := websocket.NewClient(
		websocket.WithCredentials(req.APIKey, secret),
		websocket.WithAutoReconnect(true),
	)
	if err != nil {
		return fmt.Errorf("create ws client: %w", err)
	}
	if err := newWS.Connect(ctx); err != nil {
		slog.Warn("ws connect failed, will retry in background", "err", err)
	}

	handler := websocket.NewHandler(newWS)
	_ = handler.OnBookTicker(req.Symbol, func(m *types.WSBookTicker) {
		b.mu.RLock()
		running := b.running
		b.mu.RUnlock()
		if !running {
			return
		}
		bid, _ := strconv.ParseFloat(m.BidPrice, 64)
		ask, _ := strconv.ParseFloat(m.AskPrice, 64)
		if bid > 0 && ask > 0 {
			newStrategy.UpdateMid((bid + ask) / 2)
			select {
			case b.trigger <- struct{}{}:
			default:
			}
		}
	})

	_ = handler.OnOrderUpdate(req.Symbol, func(m *types.WSOrderUpdate) {
		b.mu.RLock()
		running := b.running
		b.mu.RUnlock()
		if !running {
			return // Ignore WS events when bot is stopped
		}
		p, _ := strconv.ParseFloat(m.Price, 64)
		q, _ := strconv.ParseFloat(m.Quantity, 64)

		slog.Debug("ws order fill/update received", "id", m.OrderID, "status", m.Status)
		newStrategy.HandleOrderUpdate(string(m.OrderID), m.Symbol, m.Status, p, q, b.addInternalEvent)

		select {
		case b.trigger <- struct{}{}:
		default:
		}
	})

	b.mu.Lock()
	b.apiKey = req.APIKey
	b.secretKey = secret
	b.client = newClient
	b.cfg.Symbol = req.Symbol
	b.cfg.Spread = req.Spread
	b.cfg.OrderSize = req.OrderSize
	b.cfg.MinProfitRate = req.MinProfitRate
	b.cfg.StopLossRate = req.StopLossRate
	b.cfg.FeeRate = req.FeeRate
	b.cfg.GridLevels = levels
	b.cfg.TrendFilterRate = req.TrendFilterRate
	b.cfg.DirectionExclusivity = req.DirectionExclusivity
	b.tickSize = tickSize
	b.stepSize = stepSize
	b.wsClient = newWS
	b.strategy = newStrategy
	b.updatedAt = time.Now()
	b.mu.Unlock()

	b.addEvent("info", fmt.Sprintf("config applied symbol=%s spread=%.3f%% size=%s min-profit=%.3f%% stop-loss=%.3f%%",
		req.Symbol, req.Spread*100, req.OrderSize, req.MinProfitRate*100, req.StopLossRate*100))
	slog.Info("config applied",
		"symbol", req.Symbol, "tick_size", tickSize, "step_size", stepSize,
		"spread_pct", req.Spread*100, "size", req.OrderSize,
		"min_profit_pct", req.MinProfitRate*100, "stop_loss_pct", req.StopLossRate*100)
	return nil
}

// ── run / tick ────────────────────────────────────────────────────────────────

func (b *Bot) run(ctx context.Context) {
	ticker := time.NewTicker(b.cfg.RefreshInterval)
	defer ticker.Stop()

	for {
		// Use a slower fallback if WS is connected
		interval := b.cfg.RefreshInterval
		b.mu.RLock()
		wsLive := b.wsClient != nil && b.wsClient.IsConnected()
		b.mu.RUnlock()
		if wsLive {
			interval = 30 * time.Second
		}
		ticker.Reset(interval)

		select {
		case <-ctx.Done():
			slog.Info("shutting down, cancelling open orders")
			b.cancelAll(context.Background())
			return
		case <-b.trigger:
			if err := b.tick(ctx); err != nil {
				slog.Error("tick error", "err", err)
				b.addEvent("error", fmt.Sprintf("tick: %v", err))
			}
		case <-ticker.C:
			if err := b.tick(ctx); err != nil {
				slog.Error("tick error", "err", err)
				b.addEvent("error", fmt.Sprintf("tick: %v", err))
			}
		}
	}
}

func (b *Bot) startTrading() {
	b.mu.Lock()
	b.running = true
	b.mu.Unlock()

	b.addEvent("info", "bot started")
	slog.Info("bot started")

	select {
	case b.trigger <- struct{}{}:
	default:
	}
}

func (b *Bot) stopTrading(ctx context.Context) {
	b.mu.Lock()
	b.running = false
	b.mu.Unlock()

	b.cancelAll(ctx)
	b.addEvent("info", "bot stopped")
	slog.Info("bot stopped")
}

func (b *Bot) SeedBalance(ctx context.Context) error {
	b.mu.RLock()
	symbol := b.cfg.Symbol
	b.mu.RUnlock()

	parts := strings.Split(symbol, "_")
	baseAsset := "SOL"
	quoteAsset := "USDC"
	if len(parts) > 1 {
		baseAsset = parts[0]
		quoteAsset = parts[1]
	}

	// 1. Get current prices and balances
	ticker, err := b.client.Markets.GetTicker(ctx, services.GetTickerParams{Symbol: symbol})
	if err != nil {
		return fmt.Errorf("get ticker: %w", err)
	}
	lastPrice, _ := strconv.ParseFloat(ticker.LastPrice, 64)
	if lastPrice <= 0 {
		return fmt.Errorf("invalid price for rebalance")
	}

	balances, err := b.client.Capital.GetBalances(ctx)
	if err != nil {
		return fmt.Errorf("get balances: %w", err)
	}

	availBase, _ := strconv.ParseFloat(balances[baseAsset].Available, 64)
	availQuote, _ := strconv.ParseFloat(balances[quoteAsset].Available, 64)

	totalInQuote := availQuote + (availBase * lastPrice)
	targetBaseValue := totalInQuote / 2 // 50/50 split

	diffInBaseValue := targetBaseValue - (availBase * lastPrice)
	diffQty := math.Abs(diffInBaseValue / lastPrice)

	// Round down slightly for safety
	qtyStr := formatQuantity(diffQty*0.99, b.stepSize)
	qtyF, _ := strconv.ParseFloat(qtyStr, 64)

	if qtyF <= 0 {
		return fmt.Errorf("balance gap too small for rebalance")
	}

	side := enums.SideBid // If diffInBaseValue > 0, we need more SOL (Buy)
	label := "BUYING"
	if diffInBaseValue < 0 {
		side = enums.SideAsk // If diffInBaseValue < 0, we have too much SOL (Sell)
		label = "SELLING"
	}

	msg := fmt.Sprintf("initiating 50/50 rebalance: %s %s %s", label, qtyStr, baseAsset)
	slog.Info(msg)
	b.addInternalEvent("info", msg)

	order, err := b.client.Orders.ExecuteOrder(ctx, types.ExecuteOrderParams{
		Symbol:    symbol,
		Side:      side,
		OrderType: enums.OrderTypeMarket,
		Quantity:  qtyStr,
	})
	if err != nil {
		return fmt.Errorf("rebalance execute: %w", err)
	}

	finalMsg := fmt.Sprintf("rebalance complete: %s @ market", order.ID)
	slog.Info(finalMsg)
	b.addInternalEvent("info", finalMsg)
	return nil
}

func (b *Bot) addInternalEvent(level, msg string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.events = append(b.events, Event{
		Time:    time.Now().Format("15:04:05"),
		Level:   level,
		Message: msg,
	})
	if len(b.events) > maxEvents {
		b.events = b.events[1:]
	}
	b.updatedAt = time.Now()
}

func (b *Bot) tick(ctx context.Context) error {
	b.mu.RLock()
	client := b.client
	running := b.running
	cfg := b.cfg
	tickSize := b.tickSize
	stepSize := b.stepSize
	strategy := b.strategy
	b.mu.RUnlock()

	if client == nil || !running || strategy == nil {
		return nil
	}

	if err := strategy.Tick(ctx, client, cfg, tickSize, stepSize, b.addEvent); err != nil {
		return err
	}

	b.mu.Lock()
	b.updatedAt = time.Now()
	b.mu.Unlock()
	return nil
}

func (b *Bot) cancelAll(ctx context.Context) {
	b.mu.RLock()
	client := b.client
	symbol := b.cfg.Symbol
	strategy := b.strategy
	b.mu.RUnlock()

	if client == nil || strategy == nil {
		return
	}
	strategy.Reset(ctx, client, symbol)
}

func (b *Bot) PanicSell(ctx context.Context) error {
	slog.Warn("PANIC SELL INITIATED")
	b.mu.Lock()
	b.running = false
	client := b.client
	cfg := b.cfg
	stepSize := b.stepSize
	b.mu.Unlock()

	if client == nil {
		return fmt.Errorf("not configured")
	}

	// 1. Cancel everything
	b.cancelAll(ctx)

	// 2. Get base asset balance
	balances, err := client.Capital.GetBalances(ctx)
	if err != nil {
		return fmt.Errorf("get balances: %w", err)
	}

	parts := strings.Split(cfg.Symbol, "_")
	baseAsset := parts[0]
	bal, ok := balances[baseAsset]
	if !ok {
		return nil // Nothing to sell
	}

	qty, _ := strconv.ParseFloat(bal.Available, 64)
	if qty <= 0 {
		return nil
	}

	// 3. Market sell everything
	order, err := client.Orders.ExecuteOrder(ctx, types.ExecuteOrderParams{
		Symbol:    cfg.Symbol,
		Side:      enums.SideAsk,
		OrderType: enums.OrderTypeMarket,
		Quantity:  formatQuantity(qty, stepSize),
	})
	if err != nil {
		b.addEvent("error", "panic sell failed: "+err.Error())
		return fmt.Errorf("market sell: %w", err)
	}

	msg := fmt.Sprintf("panic sell complete: sold %s %s @ market", order.Quantity, baseAsset)
	slog.Info(msg)
	b.addEvent("info", msg)
	return nil
}

func (b *Bot) addEvent(
	level string,
	msg string,
) {
	b.mu.Lock()
	b.events = append(b.events, Event{
		Time:    time.Now().Format("15:04:05"),
		Level:   level,
		Message: msg,
	})
	if len(b.events) > maxEvents {
		b.events = b.events[len(b.events)-maxEvents:]
	}
	b.mu.Unlock()
}
