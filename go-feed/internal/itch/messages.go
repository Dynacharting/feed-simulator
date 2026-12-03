package itch

import "time"

// Message type codes matching ITCH 5.0.
type MsgType byte

const (
	MsgSystemEvent        MsgType = 'S'
	MsgStockDirectory     MsgType = 'R'
	MsgStockTradingAction MsgType = 'H'
	MsgAddOrder           MsgType = 'A'
	MsgAddOrderMPID       MsgType = 'F'
	MsgOrderExecuted      MsgType = 'E'
	MsgOrderCancel        MsgType = 'X'
	MsgOrderDelete        MsgType = 'D'
	MsgOrderReplace       MsgType = 'U'
	MsgTrade              MsgType = 'P'

	// MsgBookSnapshot is an extension to ITCH 5.0 (which has no 'G'): every
	// order resting on one symbol's book, sent only to a client that asked for
	// it (the "book" control action). See BookSnapshot.
	MsgBookSnapshot MsgType = 'G'
)

// BookOrder is one resting order in a book snapshot.
type BookOrder struct {
	OrderRef uint64
	Side     byte // 'B' or 'S'
	Shares   int32
	Price    float64
}

// System event codes.
const (
	EventStartOfMessages byte = 'O'
	EventStartOfSystem   byte = 'S'
	EventStartOfMarket   byte = 'Q'
	EventEndOfMarket     byte = 'M'
	EventEndOfSystem     byte = 'E'
	EventEndOfMessages   byte = 'C'
)

// Trading state codes.
const (
	TradingHalted  byte = 'H'
	TradingPaused  byte = 'P'
	TradingResumed byte = 'T' // trading/quoting
)

// Message is the universal message struct used throughout the simulator.
// Not all fields are used for every message type.
type Message struct {
	Type         MsgType
	Timestamp    int64 // nanoseconds since midnight UTC
	StockLocate  uint16
	TrackingNum  uint16
	Stock        string // 8-char ticker
	OrderRef     uint64
	OrigOrderRef uint64 // for replace messages
	Side         byte   // 'B' or 'S'
	Shares       int32
	Price        float64
	MatchNumber  uint64
	MPID         string // 4-char market participant
	EventCode    byte   // for system events
	// Date is the session date (YYYY-MM-DD, in SessionZone) that Timestamp's
	// midnight counts from. Set by Clock.Stamp on session-start messages only,
	// and sent only in JSON — an extension to ITCH (see SessionStart).
	Date         string
	TradingState byte // for trading action
	Reserved     byte

	// Orders is a book snapshot's resting orders (MsgBookSnapshot only): bids
	// best price first, then asks best price first, each price level oldest
	// (highest time priority) first — the order a consumer's book holds them in.
	Orders []BookOrder

	// Stock Directory fields
	MarketCategory      byte
	FinancialStatus     byte
	RoundLotSize        int32
	RoundLotsOnly       byte
	IssueClassification byte
	IssueSubType        [2]byte
	Authenticity        byte
	ShortSaleThreshold  byte
	IPOFlag             byte
	LULDRefPriceTier    byte
	ETPFlag             byte
	ETPLeverageFactor   int32
	InverseIndicator    byte

	// Simulator-internal metadata. Neither field is ever encoded on the wire
	// (EncodeJSON/EncodeBinary ignore them); they exist so the producer can tell
	// the persistence path and the timestamper what the wire format cannot.

	// Aggressor is the side ('B'/'S') of the aggressive order that caused an
	// OrderExecuted. ITCH's E carries no side; the trade log needs one.
	Aggressor byte
	// ExecGroup, when non-zero, identifies the aggressive order an execution
	// belongs to. Adjacent messages with the same non-zero ExecGroup are one
	// matching event and share one timestamp (see Clock.Stamp).
	ExecGroup uint64
}

// SessionStart returns an unstamped session-start message: a market-wide
// (stockLocate 0) system event 'O', Start of Messages. Clock.Stamp fills its
// Timestamp and its Date. In JSON it carries "date" and "tz", which tell a
// consumer which day the ITCH nanoseconds-since-midnight count from; in binary
// it is the plain 12-byte ITCH system event.
func SessionStart() Message {
	return Message{Type: MsgSystemEvent, EventCode: EventStartOfMessages}
}

// BookSnapshot returns an unstamped book snapshot for one symbol. The stream
// clock stamps it like any other message, and that timestamp is its stream
// point: the snapshot is the book after every message on the stream before it
// and before every message after it, so a consumer replaces its book for
// stockLocate with orders and applies the live messages that follow.
func BookSnapshot(stockLocate uint16, stock string, orders []BookOrder) Message {
	return Message{Type: MsgBookSnapshot, StockLocate: stockLocate, Stock: stock, Orders: orders}
}

// IsSessionStart reports whether m is a session-start message.
func IsSessionStart(m *Message) bool {
	return m.Type == MsgSystemEvent && m.EventCode == EventStartOfMessages
}

// NanosFromMidnight returns the current nanoseconds since midnight UTC.
func NanosFromMidnight() int64 {
	now := time.Now().UTC()
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	return now.Sub(midnight).Nanoseconds()
}

// Price4 converts a float64 price to ITCH 4-decimal fixed-point (uint32).
// e.g., 125.50 -> 1255000
func Price4(price float64) uint32 {
	return uint32(price * 10000)
}

// Price4ToFloat converts ITCH fixed-point back to float64.
func Price4ToFloat(p uint32) float64 {
	return float64(p) / 10000
}

// PadStock right-pads a ticker to 8 bytes with spaces.
func PadStock(ticker string) [8]byte {
	var b [8]byte
	copy(b[:], ticker)
	for i := len(ticker); i < 8; i++ {
		b[i] = ' '
	}
	return b
}

// PadMPID right-pads an MPID to 4 bytes with spaces.
func PadMPID(mpid string) [4]byte {
	var b [4]byte
	copy(b[:], mpid)
	for i := len(mpid); i < 4; i++ {
		b[i] = ' '
	}
	return b
}
