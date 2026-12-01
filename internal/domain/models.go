package domain

import (
	"time"

	"github.com/shopspring/decimal"
)

const (
	DataTypeBroksum    = "BROKSUM"
	DataTypeOrderBook  = "ORDERBOOK"
	DataTypeDoneDetail = "DONE_DETAIL"
	DataTypeTradeBook  = "TRADE_BOOK"

	StatusPending = "PENDING"
	StatusDone    = "DONE"
	StatusFailed  = "FAILED"

	AuthStatusActive  = "ACTIVE"
	AuthStatusExpired = "EXPIRED"

	SideBuy  = "BUY"
	SideSell = "SELL"
	SideBid  = "BID"
	SideAsk  = "ASK"

	ActionBuy   = "BUY"
	ActionSell  = "SELL"
	ActionOther = "OTHER"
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
	ID           int64
	Ticker       string
	TradeDate    time.Time
	CapturedAt   time.Time
	LastPrice    decimal.Decimal
	PrevClose    decimal.Decimal
	OpenPrice    decimal.Decimal
	HighPrice    decimal.Decimal
	LowPrice     decimal.Decimal
	ARAPrice     decimal.Decimal
	ARBPrice     decimal.Decimal
	AvgPrice     decimal.Decimal
	VolumeLot    int64
	ValueIDR     decimal.Decimal
	Freq         int64
	ForeignBuy   decimal.Decimal
	ForeignSell  decimal.Decimal
	TotalBidLot  int64
	TotalAskLot  int64
	TotalBidFreq int64
	TotalAskFreq int64
	IEP          decimal.Decimal
	IEV          int64
	Levels       []OrderBookLevel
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

type DoneDetail struct {
	TradeDate    time.Time
	Ticker       string
	TradeNumber  string
	TradeTime    string
	Price        decimal.Decimal
	Lot          decimal.Decimal
	Value        decimal.Decimal
	ChangeText   string
	Action       string
	MarketBoard  string
	BuyerBroker  string
	BuyerType    string
	SellerBroker string
	SellerType   string
	CreatedAt    time.Time
}

type DoneDetailFilter struct {
	Ticker      string
	TradeDate   string
	BrokerCode  string
	BrokerSide  string
	Action      string
	MarketBoard string
	MinLot      int64
	SortBy      string
	SortDir     string
	Limit       int
	Offset      int
}

type DoneDetailPriceBucket struct {
	Price      decimal.Decimal
	BuyLot     decimal.Decimal
	SellLot    decimal.Decimal
	OtherLot   decimal.Decimal
	TotalLot   decimal.Decimal
	TotalValue decimal.Decimal
	TradeCount int64
}

type DoneDetailSummary struct {
	TotalTrades  int64
	TotalLot     decimal.Decimal
	TotalValue   decimal.Decimal
	VWAP         decimal.Decimal
	HakaLot      decimal.Decimal
	HakaValue    decimal.Decimal
	HakaTrades   int64
	HakiLot      decimal.Decimal
	HakiValue    decimal.Decimal
	HakiTrades   int64
	HighPrice    decimal.Decimal
	LowPrice     decimal.Decimal
	LastPrice    decimal.Decimal
	PriceBuckets []DoneDetailPriceBucket
	MaxBucketLot decimal.Decimal
}

type TradeBookLevel struct {
	TradeDate      time.Time
	Ticker         string
	Price          decimal.Decimal
	PrevClose      decimal.Decimal
	BuyLot         decimal.Decimal
	BuyFreq        int
	BuyValue       decimal.Decimal
	SellLot        decimal.Decimal
	SellFreq       int
	SellValue      decimal.Decimal
	PreOpenLot     decimal.Decimal
	PreOpenFreq    int
	PreOpenValue   decimal.Decimal
	PostCloseLot   decimal.Decimal
	PostCloseFreq  int
	PostCloseValue decimal.Decimal
	TotalLot       decimal.Decimal
	TotalFreq      int
	TotalValue     decimal.Decimal
	CreatedAt      time.Time
}

type TradeBookSummary struct {
	Levels         []TradeBookLevel
	PrevClose      decimal.Decimal
	VWAP           decimal.Decimal
	HighPrice      decimal.Decimal
	LowPrice       decimal.Decimal
	TotalLot       decimal.Decimal
	TotalValue     decimal.Decimal
	BuyLot         decimal.Decimal
	BuyValue       decimal.Decimal
	SellLot        decimal.Decimal
	SellValue      decimal.Decimal
	PreOpenLot     decimal.Decimal
	PreOpenValue   decimal.Decimal
	PostCloseLot   decimal.Decimal
	PostCloseValue decimal.Decimal
	MaxLevelLot    decimal.Decimal
	TotalFreq      int64
	BuyFreq        int64
	SellFreq       int64
	PreOpenFreq    int64
	PostCloseFreq  int64
}

type TapeCaptureState struct {
	LogStatus    string
	RowCount     int64
	CapturedAt   *time.Time
	ErrorMessage string
}

type TradeNumberBounds struct {
	MinTradeNumber string
	MaxTradeNumber string
	RowCount       int64
}
