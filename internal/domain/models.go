package domain

import (
	"time"

	"github.com/shopspring/decimal"
)

const (
	DataTypeBroksum   = "BROKSUM"
	DataTypeOrderBook = "ORDERBOOK"

	StatusPending = "PENDING"
	StatusDone    = "DONE"
	StatusFailed  = "FAILED"

	AuthStatusActive  = "ACTIVE"
	AuthStatusExpired = "EXPIRED"

	SideBuy  = "BUY"
	SideSell = "SELL"
	SideBid  = "BID"
	SideAsk  = "ASK"
)

type Ticker struct {
	Ticker      string
	CompanyName string
	IsActive    bool
	ListedDate  *time.Time
	UpdatedAt   time.Time
}

type AuthSession struct {
	Provider     string
	AccessToken  string
	RefreshToken string
	ExpiresAt    *time.Time
	Status       string
	UpdatedAt    time.Time
}

type TokenStatus struct {
	Provider        string
	Status          string
	HasAccessToken  bool
	HasRefreshToken bool
	IssuedAt        *time.Time
	ExpiresAt       *time.Time
	IsExpired       bool
	TimeRemaining   string
	UpdatedAt       time.Time
}

type CaptureLog struct {
	TradeDate    time.Time
	Ticker       string
	DataType     string
	Status       string
	AttemptCount int
	RowCount     int
	ErrorMessage string
	CapturedAt   *time.Time
	UpdatedAt    time.Time
}

type CaptureJob struct {
	TradeDate       time.Time
	Ticker          string
	DataType        string
	AttemptCount    int
	UseLatestPeriod bool
}

type BrokerSummary struct {
	TradeDate       time.Time
	Ticker          string
	BrokerCode      string
	Side            string
	BrokerType      string
	Lot             int64
	GrossShares     int64
	Value           decimal.Decimal
	GrossValue      decimal.Decimal
	AvgPrice        decimal.Decimal
	Freq            int
	TransactionType string
	MarketBoard     string
	InvestorType    string
	CreatedAt       time.Time
}

type OrderBookSnapshot struct {
	ID          int64
	Ticker      string
	TradeDate   time.Time
	CapturedAt  time.Time
	LastPrice   decimal.Decimal
	PrevClose   decimal.Decimal
	TotalBidLot int64
	TotalAskLot int64
	Levels      []OrderBookLevel
}

type OrderBookLevel struct {
	SnapshotID int64
	Side       string
	LevelRank  int16
	Price      decimal.Decimal
	VolumeLot  int64
	QueueCount int
}

type DashboardStats struct {
	ActiveTickers     int64
	LatestDate        string
	LatestDone        int64
	LatestPending     int64
	LatestFailed      int64
	TotalBroksumRows  int64
	LatestOrderBookAt *time.Time
}

type DateProgress struct {
	TradeDate time.Time
	DataType  string
	Total     int64
	Done      int64
	Pending   int64
	Failed    int64
}

func (p DateProgress) DonePercent() int {
	if p.Total <= 0 {
		return 0
	}
	return int((p.Done * 100) / p.Total)
}

type LogFilter struct {
	TradeDate string
	DataType  string
	Status    string
	Ticker    string
	RowFilter string
	SortBy    string
	SortDir   string
	Limit     int
	Offset    int
}

type TickerFilter struct {
	Search  string
	Status  string
	SortBy  string
	SortDir string
	Limit   int
	Offset  int
}

type BroksumFilter struct {
	Ticker     string
	TradeDate  string
	BrokerType string
	BrokerCode string
	Side       string
	SortBy     string
	SortDir    string
}

type TickerFlowSummary struct {
	Ticker      string
	CompanyName string
	TradeDate   string
	BuyValue    decimal.Decimal
	SellValue   decimal.Decimal
	BuyLot      int64
	ForeignNet  decimal.Decimal
	TopBuyer    string
	TopSeller   string
	BrokerCount int
}

type MarketBroksumOverview struct {
	TradeDate       string
	TickersCovered  int64
	TotalBuyValue   decimal.Decimal
	TotalSellValue  decimal.Decimal
	TotalBuyLot     int64
	ForeignNetValue decimal.Decimal
	TopActive       []TickerFlowSummary
	TopForeignBuy   []TickerFlowSummary
	TopForeignSell  []TickerFlowSummary
}

type EmitterTrendPoint struct {
	TradeDate        string
	BuyValue         decimal.Decimal
	SellValue        decimal.Decimal
	Top5BuyValue     decimal.Decimal
	Top5SellValue    decimal.Decimal
	ForeignBuyValue  decimal.Decimal
	ForeignSellValue decimal.Decimal
	ForeignNet       decimal.Decimal
	BuyLot           int64
	AvgPrice         decimal.Decimal
	BrokerCount      int
}

type EmitterTrend struct {
	Ticker         string
	CompanyName    string
	LatestDate     string
	DaysCount      int
	Points         []EmitterTrendPoint
	TopBuys        []BrokerSummary
	TopSells       []BrokerSummary
	TotalBuyValue  decimal.Decimal
	ForeignNet     decimal.Decimal
	LatestAvgPrice decimal.Decimal
	PriceChangePct float64
}
