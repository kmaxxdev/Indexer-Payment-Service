package parser

import (
	"fmt"

	"github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// --- PUMP.FUN EVENTS ---

type PumpFunTradeEvent struct {
	Mint                 solana.PublicKey
	SolAmount            uint64
	TokenAmount          uint64
	IsBuy                bool
	User                 solana.PublicKey
	Timestamp            int64
	VirtualSolReserves   uint64
	VirtualTokenReserves uint64
	RealSolReserves      uint64
	RealTokenReserves    uint64
	// --- fee / creator / cashback tail (pump update) ---
	// Field order is mandatory: Borsh is positional. We decode through
	// buyback_fee; the trailing `shareholders` vec and quote_* fields are
	// intentionally left unread (safe — Borsh ignores trailing bytes).
	FeeRecipient           solana.PublicKey
	FeeBasisPoints         uint64
	Fee                    uint64
	Creator                solana.PublicKey
	CreatorFeeBasisPoints  uint64
	CreatorFee             uint64
	TrackVolume            bool
	TotalUnclaimedTokens   uint64
	TotalClaimedTokens     uint64
	CurrentSolVolume       uint64
	LastUpdateTimestamp    int64
	IxName                 string
	MayhemMode             bool
	CashbackFeeBasisPoints uint64
	Cashback               uint64
	BuybackFeeBasisPoints  uint64
	BuybackFee             uint64
}

type PumpFunCreateEvent struct {
	Name                 string
	Symbol               string
	Uri                  string
	Mint                 solana.PublicKey
	BondingCurve         solana.PublicKey
	User                 solana.PublicKey
	Creator              solana.PublicKey
	Timestamp            int64
	VirtualTokenReserves uint64
	VirtualSolReserves   uint64
	RealTokenReserves    uint64
	TokenTotalSupply     uint64
	TokenProgram         solana.PublicKey
	IsMayhemMode         bool
	IsCashbackEnabled    bool
	// --- pump update tail: non-WSOL (USDC) quote pairing ---
	QuoteMint            solana.PublicKey
	VirtualQuoteReserves uint64
}

type PumpFunCompleteEvent struct {
	User         solana.PublicKey
	Mint         solana.PublicKey
	BondingCurve solana.PublicKey
	Timestamp    int64
}

type PumpFunMigrationEvent struct {
	User             solana.PublicKey
	Mint             solana.PublicKey
	MintAmount       uint64
	SolAmount        uint64
	PoolMigrationFee uint64
	BondingCurve     solana.PublicKey
	Timestamp        int64
	Pool             solana.PublicKey
}

// --- PUMPSWAP EVENTS ---

type PumpSwapBuyEvent struct {
	Timestamp              int64
	BaseAmountOut          uint64
	MaxQuoteAmountIn       uint64
	UserBaseTokenReserves  uint64
	UserQuoteTokenReserves uint64
	PoolBaseTokenReserves  uint64
	PoolQuoteTokenReserves uint64
	QuoteAmountIn          uint64
	LpFeeBasisPoints       uint64
	LpFee                  uint64
	ProtocolFeeBasisPoints uint64
	ProtocolFee            uint64
	QuoteAmountInWithLpFee uint64
	UserQuoteAmountIn      uint64
	Pool                   solana.PublicKey // <-- Достаем Pool
	User                   solana.PublicKey // <-- Достаем Maker'а
	// --- creator-fee tail (pump update). Decoded through coin_creator_fee;
	// trailing track_volume/accumulator/ix_name/cashback fields left unread. ---
	UserBaseTokenAccount             solana.PublicKey
	UserQuoteTokenAccount            solana.PublicKey
	ProtocolFeeRecipient             solana.PublicKey
	ProtocolFeeRecipientTokenAccount solana.PublicKey
	CoinCreator                      solana.PublicKey
	CoinCreatorFeeBasisPoints        uint64
	CoinCreatorFee                   uint64
}

type PumpSwapSellEvent struct {
	Timestamp                  int64
	BaseAmountIn               uint64
	MinQuoteAmountOut          uint64
	UserBaseTokenReserves      uint64
	UserQuoteTokenReserves     uint64
	PoolBaseTokenReserves      uint64
	PoolQuoteTokenReserves     uint64
	QuoteAmountOut             uint64
	LpFeeBasisPoints           uint64
	LpFee                      uint64
	ProtocolFeeBasisPoints     uint64
	ProtocolFee                uint64
	QuoteAmountOutWithoutLpFee uint64
	UserQuoteAmountOut         uint64
	Pool                       solana.PublicKey // <-- Достаем Pool
	User                       solana.PublicKey // <-- Достаем Maker'а
	// --- creator-fee tail (pump update). Decoded through coin_creator_fee;
	// trailing cashback/buyback fields left unread. ---
	UserBaseTokenAccount             solana.PublicKey
	UserQuoteTokenAccount            solana.PublicKey
	ProtocolFeeRecipient             solana.PublicKey
	ProtocolFeeRecipientTokenAccount solana.PublicKey
	CoinCreator                      solana.PublicKey
	CoinCreatorFeeBasisPoints        uint64
	CoinCreatorFee                   uint64
}

// --- DECODERS ---

func DecodeTradeEvent(data []byte) (*PumpFunTradeEvent, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("too short")
	}
	var event PumpFunTradeEvent
	err := bin.UnmarshalBorsh(&event, data[8:])
	return &event, err
}

func DecodeCreateEvent(data []byte) (*PumpFunCreateEvent, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("too short")
	}
	var event PumpFunCreateEvent
	err := bin.UnmarshalBorsh(&event, data[8:])
	return &event, err
}

func DecodeCompleteEvent(data []byte) (*PumpFunCompleteEvent, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("too short")
	}
	var event PumpFunCompleteEvent
	err := bin.UnmarshalBorsh(&event, data[8:])
	return &event, err
}

func DecodeMigrationEvent(data []byte) (*PumpFunMigrationEvent, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("too short")
	}
	var event PumpFunMigrationEvent
	err := bin.UnmarshalBorsh(&event, data[8:])
	return &event, err
}

func DecodePumpSwapBuy(data []byte) (*PumpSwapBuyEvent, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("too short")
	}
	var event PumpSwapBuyEvent
	err := bin.UnmarshalBorsh(&event, data[8:])
	return &event, err
}

func DecodePumpSwapSell(data []byte) (*PumpSwapSellEvent, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("too short")
	}
	var event PumpSwapSellEvent
	err := bin.UnmarshalBorsh(&event, data[8:])
	return &event, err
}
