// Package aicredits provides an atomic credit balance ledger, double-spend-proof pre-flight
// holds with partial settlement and release, idempotent grants/clawbacks/debits, and a fenced
// at-least-once meter outbox for Laravel Go applications.
package aicredits

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode"

	laravel "go.laravel.com"
)

const (
	// MinReservationTTL is the shortest allowed hold lifetime.
	MinReservationTTL = 10 * time.Second
	// MaxReservationTTL is the longest allowed hold lifetime (24 hours).
	MaxReservationTTL = 24 * time.Hour
	// DefaultReservationTTL is the default hold lifetime (15 minutes).
	DefaultReservationTTL = 900 * time.Second

	// MaxAllowedSingleOp is the hard ceiling on a single grant, clawback, debit, or hold.
	MaxAllowedSingleOp int64 = 1_000_000_000
	// MaxAccountBalance is the hard ceiling on an account balance.
	MaxAccountBalance int64 = 1_000_000_000_000

	DefaultMaxSingleGrant       int64 = 1_000_000
	DefaultMaxSingleReservation int64 = 100_000
	DefaultMaxOutboxAttempts          = 8
	DefaultOutboxBackoffBase          = 15 * time.Second
	DefaultOutboxLease                = 60 * time.Second
	DefaultOutboxSinkTimeout          = 30 * time.Second

	maxOwnerIDLen   = 128
	maxKeyLen       = 191
	maxReasonLen    = 128
	maxEventNameLen = 128
	maxHoldIDLen    = 64
	maxMetadataSize = 16 * 1024
	maxBackoff      = time.Hour
	maxLastErrChars = 300
)

// ErrorKind categorizes domain errors returned by aicredits.
type ErrorKind int

const (
	ErrKindInsufficientCredits ErrorKind = iota + 1
	ErrKindNotFound
	ErrKindIdempotencyConflict
	ErrKindInvalidHoldState
	ErrKindBalanceCapacityExceeded
	ErrKindInvalidInput
	ErrKindInvalidConfig
)

// Sentinel errors for errors.Is checks.
var (
	ErrInsufficientCredits     = &Error{Kind: ErrKindInsufficientCredits, Message: "insufficient AI credits available"}
	ErrNotFound                = &Error{Kind: ErrKindNotFound, Message: "credit hold not found"}
	ErrIdempotencyConflict     = &Error{Kind: ErrKindIdempotencyConflict, Message: "idempotency key reused with conflicting parameters"}
	ErrInvalidHoldState        = &Error{Kind: ErrKindInvalidHoldState, Message: "invalid hold state transition"}
	ErrBalanceCapacityExceeded = &Error{Kind: ErrKindBalanceCapacityExceeded, Message: "account balance would exceed supported capacity"}
	ErrInvalidInput            = &Error{Kind: ErrKindInvalidInput, Message: "invalid AI credits input"}
	ErrInvalidConfig           = &Error{Kind: ErrKindInvalidConfig, Message: "invalid AI credits configuration"}
)

// Error is a typed aicredits error implementing StatusCode() int for Laravel HTTP responses.
type Error struct {
	Kind    ErrorKind
	Message string
	Err     error
}

func (e *Error) Error() string {
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return "aicredits error"
}

func (e *Error) Unwrap() error { return e.Err }

func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Kind == e.Kind
}

// StatusCode maps domain errors to HTTP status codes matching laravel-rust-ai-credits.
func (e *Error) StatusCode() int {
	switch e.Kind {
	case ErrKindInsufficientCredits:
		return http.StatusPaymentRequired
	case ErrKindNotFound:
		return http.StatusNotFound
	case ErrKindIdempotencyConflict, ErrKindInvalidHoldState, ErrKindBalanceCapacityExceeded:
		return http.StatusConflict
	case ErrKindInvalidInput:
		return http.StatusUnprocessableEntity
	default:
		return http.StatusInternalServerError
	}
}

func invalidInput(format string, args ...any) error {
	return &Error{Kind: ErrKindInvalidInput, Message: "invalid AI credits input: " + fmt.Sprintf(format, args...)}
}

func invalidConfig(format string, args ...any) error {
	return &Error{Kind: ErrKindInvalidConfig, Message: "invalid AI credits configuration: " + fmt.Sprintf(format, args...)}
}

// Account represents an owner's atomic credit balance and currently reserved holds.
// Invariant: 0 <= Reserved <= Balance and Available == Balance - Reserved.
type Account struct {
	OwnerID   string `json:"ownerId"`
	Balance   int64  `json:"balance"`
	Reserved  int64  `json:"reserved"`
	Available int64  `json:"available"`
}

// EntryType identifies the kind of ledger mutation recorded in LedgerEntry.
type EntryType string

const (
	EntryGrant    EntryType = "grant"
	EntryClawback EntryType = "clawback"
	EntryDebit    EntryType = "debit"
	EntrySettle   EntryType = "settle"
)

// LedgerEntry is an immutable record of a balance mutation.
type LedgerEntry struct {
	ID              string         `json:"id"`
	OwnerID         string         `json:"ownerId"`
	IdempotencyKey  string         `json:"-"`
	Type            EntryType      `json:"type"`
	Amount          int64          `json:"amount"`
	RequestedAmount int64          `json:"requestedAmount"`
	Reason          string         `json:"reason,omitempty"`
	Metadata        map[string]any `json:"metadata,omitempty"`
	HoldID          string         `json:"holdId,omitempty"`
	BalanceAfter    int64          `json:"balanceAfter"`
	CreatedAt       time.Time      `json:"createdAt"`
}

// HoldStatus tracks the lifecycle state of a pre-flight credit hold.
type HoldStatus string

const (
	HoldReserved HoldStatus = "reserved"
	HoldSettled  HoldStatus = "settled"
	HoldReleased HoldStatus = "released"
	HoldExpired  HoldStatus = "expired"
)

// Hold represents an atomic pre-flight credit reservation.
type Hold struct {
	ID             string         `json:"id"`
	OwnerID        string         `json:"ownerId"`
	IdempotencyKey string         `json:"-"`
	Amount         int64          `json:"amount"`
	ReservedAmount int64          `json:"reservedAmount"`
	Status         HoldStatus     `json:"status"`
	MeterEventName string         `json:"meterEventName"`
	Metadata       map[string]any `json:"metadata,omitempty"`
	ExpiresAt      time.Time      `json:"expiresAt"`
	FinalizedAt    *time.Time     `json:"finalizedAt,omitempty"`
	CreatedAt      time.Time      `json:"createdAt"`
	UpdatedAt      time.Time      `json:"updatedAt"`
}

// HoldResult explicitly distinguishes newly created holds from idempotent replays so
// callers never launch duplicate downstream AI jobs for the same hold.
type HoldResult struct {
	Hold    Hold `json:"hold"`
	Created bool `json:"created"`
}

// OutboxStatus tracks delivery status of a meter outbox event.
type OutboxStatus string

const (
	OutboxPending OutboxStatus = "pending"
	OutboxSent    OutboxStatus = "sent"
	OutboxFailed  OutboxStatus = "failed"
)

// OutboxEvent is a durable meter event enqueued atomically upon Hold settlement.
// Receivers MUST deduplicate on EventKey (which equals the Hold ID).
type OutboxEvent struct {
	ID            int64          `json:"id"`
	HoldID        string         `json:"holdId"`
	EventKey      string         `json:"eventKey"`
	OwnerID       string         `json:"ownerId"`
	EventName     string         `json:"eventName"`
	Amount        int64          `json:"amount"`
	Metadata      map[string]any `json:"metadata,omitempty"`
	CommittedAt   time.Time      `json:"committedAt"`
	Status        OutboxStatus   `json:"status"`
	Attempts      int            `json:"attempts"`
	LastError     string         `json:"lastError,omitempty"`
	NextAttemptAt time.Time      `json:"nextAttemptAt"`
	SentAt        *time.Time     `json:"sentAt,omitempty"`
}

// ClaimedOutboxEvent pairs an OutboxEvent with its fencing claim token.
type ClaimedOutboxEvent struct {
	Event      OutboxEvent
	ClaimToken string
}

// FlushOutboxReport summarizes one batch execution of FlushOutbox.
type FlushOutboxReport struct {
	Claimed      int `json:"claimed"`
	Sent         int `json:"sent"`
	Failed       int `json:"failed"`
	DeadLettered int `json:"deadLettered"`
	LostLease    int `json:"lostLease"`
}

// GrantRequest adds credits idempotently to an owner's account.
type GrantRequest struct {
	OwnerID        string
	Amount         int64
	IdempotencyKey string
	Reason         string
	Metadata       map[string]any
}

// ClawbackRequest idempotently revokes available credits (e.g. refund or chargeback).
// When AllowPartial is true, deducts up to Available without touching Reserved credits.
type ClawbackRequest struct {
	OwnerID        string
	Amount         int64
	IdempotencyKey string
	Reason         string
	AllowPartial   bool
	Metadata       map[string]any
}

// DebitRequest directly deducts credits idempotently from Available balance.
type DebitRequest struct {
	OwnerID        string
	Amount         int64
	IdempotencyKey string
	Reason         string
	Metadata       map[string]any
}

// HoldRequest reserves credits atomically before running an AI job.
type HoldRequest struct {
	OwnerID        string
	Amount         int64
	IdempotencyKey string
	MeterEventName string
	Metadata       map[string]any
	TTL            time.Duration
}

// Config configures the aicredits package and Service.
type Config struct {
	DefaultReservationTTL time.Duration
	MaxSingleGrant        int64
	MaxSingleReservation  int64
	MaxOutboxAttempts     int
	OutboxBackoffBase     time.Duration
	OutboxLease           time.Duration
	OutboxSinkTimeout     time.Duration
	Store                 Store
	Now                   func() time.Time
}

// DefaultConfig returns a valid Config populated with production-safe defaults.
func DefaultConfig() Config {
	return Config{
		DefaultReservationTTL: DefaultReservationTTL,
		MaxSingleGrant:        DefaultMaxSingleGrant,
		MaxSingleReservation:  DefaultMaxSingleReservation,
		MaxOutboxAttempts:     DefaultMaxOutboxAttempts,
		OutboxBackoffBase:     DefaultOutboxBackoffBase,
		OutboxLease:           DefaultOutboxLease,
		OutboxSinkTimeout:     DefaultOutboxSinkTimeout,
	}
}

// Validate checks all configuration bounds and invariants matching laravel-rust-ai-credits.
func (c Config) Validate() error {
	if c.DefaultReservationTTL < MinReservationTTL || c.DefaultReservationTTL > MaxReservationTTL {
		return invalidConfig("DefaultReservationTTL must be %s..=%s", MinReservationTTL, MaxReservationTTL)
	}
	if c.MaxSingleGrant < 1 || c.MaxSingleGrant > MaxAllowedSingleOp {
		return invalidConfig("MaxSingleGrant must be 1..=%d", MaxAllowedSingleOp)
	}
	if c.MaxSingleReservation < 1 || c.MaxSingleReservation > MaxAllowedSingleOp {
		return invalidConfig("MaxSingleReservation must be 1..=%d", MaxAllowedSingleOp)
	}
	if c.MaxOutboxAttempts <= 0 || c.MaxOutboxAttempts > 100 {
		return invalidConfig("MaxOutboxAttempts must be 1..=100")
	}
	if c.OutboxBackoffBase <= 0 || c.OutboxBackoffBase > time.Hour {
		return invalidConfig("OutboxBackoffBase must be 1ns..=1h")
	}
	if c.OutboxLease < 5*time.Second || c.OutboxLease > time.Hour {
		return invalidConfig("OutboxLease must be 5s..=1h")
	}
	if c.OutboxSinkTimeout <= 0 || c.OutboxSinkTimeout >= c.OutboxLease {
		return invalidConfig("OutboxSinkTimeout must be positive and strictly less than OutboxLease")
	}
	return nil
}

// Store is the atomic persistence interface for credit accounts, holds, ledger entries, and outbox.
type Store interface {
	Account(ctx context.Context, ownerID string) (Account, error)
	Ledger(ctx context.Context, ownerID string) ([]LedgerEntry, error)
	ApplyGrant(ctx context.Context, req GrantRequest, canonicalMeta string, now time.Time) (LedgerEntry, Account, error)
	ApplyClawback(ctx context.Context, req ClawbackRequest, canonicalMeta string, now time.Time) (LedgerEntry, Account, error)
	ApplyDebit(ctx context.Context, req DebitRequest, canonicalMeta string, now time.Time) (LedgerEntry, Account, error)
	CreateHold(ctx context.Context, req HoldRequest, canonicalMeta string, ttl time.Duration, now time.Time) (HoldResult, error)
	GetHold(ctx context.Context, holdID string) (Hold, bool, error)
	ExtendHold(ctx context.Context, ownerID, holdID string, extraTTL time.Duration, now time.Time) (Hold, error)
	SettleHold(ctx context.Context, ownerID, holdID string, actualAmount *int64, now time.Time) (Hold, LedgerEntry, error)
	ReleaseHold(ctx context.Context, ownerID, holdID string, now time.Time) (Hold, error)
	ReleaseExpiredHolds(ctx context.Context, limit int, now time.Time) (int, error)
	ClaimOutbox(ctx context.Context, batchSize, maxAttempts int, lease time.Duration, now time.Time) ([]ClaimedOutboxEvent, error)
	CompleteOutbox(ctx context.Context, id int64, claimToken string, now time.Time) (bool, error)
	FailOutbox(ctx context.Context, id int64, claimToken, errMsg string, maxAttempts int, backoffBase time.Duration, now time.Time) (deadLettered bool, ok bool, err error)
	RedriveFailedOutbox(ctx context.Context, id int64, now time.Time) (bool, error)
	OutboxCounts(ctx context.Context) (pending int64, failed int64, err error)
}

// Service manages atomic AI credit accounts, holds, ledger entries, and meter outbox delivery.
// It also implements laravel.Package so apps can install it via laravel.Options.Packages.
type Service struct {
	configure []func(*Config)
	mu        sync.RWMutex
	cfg       Config
	store     Store
	now       func() time.Time
}

var _ laravel.Package = (*Service)(nil)

// New returns an aicredits Laravel package. Each configure callback runs after reading
// AI_CREDITS_* environment variables during Register.
func New(configure ...func(*Config)) *Service {
	return &Service{configure: configure}
}

// NewService constructs a standalone validated Service without a Laravel application.
// If cfg.Store is nil, a fresh race-free MemoryStore is created.
func NewService(cfg Config) (*Service, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	store := cfg.Store
	if store == nil {
		store = NewMemoryStore()
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return &Service{
		cfg:   cfg,
		store: store,
		now:   nowFn,
	}, nil
}

// Register installs aicredits in a Laravel application, reading AI_CREDITS_* settings
// from app.Env(), validating them at startup, and binding *Service into app.Services.
func (s *Service) Register(app *laravel.Registrar) error {
	env := app.Env()
	cfg := DefaultConfig()
	cfg.DefaultReservationTTL = time.Duration(env.Int("AI_CREDITS_RESERVATION_TTL_SECS", int(DefaultReservationTTL/time.Second))) * time.Second
	cfg.MaxSingleGrant = int64(env.Int("AI_CREDITS_MAX_SINGLE_GRANT", int(DefaultMaxSingleGrant)))
	cfg.MaxSingleReservation = int64(env.Int("AI_CREDITS_MAX_SINGLE_RESERVATION", int(DefaultMaxSingleReservation)))
	cfg.MaxOutboxAttempts = env.Int("AI_CREDITS_MAX_OUTBOX_ATTEMPTS", DefaultMaxOutboxAttempts)
	cfg.OutboxBackoffBase = time.Duration(env.Int("AI_CREDITS_OUTBOX_BACKOFF_SECS", int(DefaultOutboxBackoffBase/time.Second))) * time.Second
	cfg.OutboxLease = time.Duration(env.Int("AI_CREDITS_OUTBOX_LEASE_SECS", int(DefaultOutboxLease/time.Second))) * time.Second
	cfg.OutboxSinkTimeout = time.Duration(env.Int("AI_CREDITS_OUTBOX_SINK_TIMEOUT_SECS", int(DefaultOutboxSinkTimeout/time.Second))) * time.Second

	for _, change := range s.configure {
		if change != nil {
			change(&cfg)
		}
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	store := cfg.Store
	if store == nil {
		store = NewMemoryStore()
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}

	s.mu.Lock()
	s.cfg = cfg
	s.store = store
	s.now = nowFn
	s.mu.Unlock()

	app.Services(s)
	return nil
}

// From returns the aicredits *Service installed on ctx's Laravel application.
func From(ctx context.Context) *Service {
	return laravel.ServicesOf[*Service](ctx)
}

func (s *Service) snapshot() (Config, Store, func() time.Time, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.store == nil {
		return Config{}, nil, nil, invalidConfig("aicredits service is not initialized; call Register or NewService")
	}
	nowFn := s.now
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	return s.cfg, s.store, nowFn, nil
}

// Account returns an owner's current balance, reserved, and available credits (zeros if unknown).
func (s *Service) Account(ctx context.Context, ownerID string) (Account, error) {
	if err := validateStrictID("owner_id", ownerID, maxOwnerIDLen); err != nil {
		return Account{}, err
	}
	_, store, _, err := s.snapshot()
	if err != nil {
		return Account{}, err
	}
	return store.Account(ctx, ownerID)
}

// Ledger returns immutable ledger entries for ownerID in chronological order.
func (s *Service) Ledger(ctx context.Context, ownerID string) ([]LedgerEntry, error) {
	if err := validateStrictID("owner_id", ownerID, maxOwnerIDLen); err != nil {
		return nil, err
	}
	_, store, _, err := s.snapshot()
	if err != nil {
		return nil, err
	}
	return store.Ledger(ctx, ownerID)
}

// Grant idempotently adds credits to an owner's account. Re-submitting the same
// IdempotencyKey with identical parameters returns the original LedgerEntry without double-applying.
// Re-submitting with different parameters returns ErrIdempotencyConflict (HTTP 409).
func (s *Service) Grant(ctx context.Context, req GrantRequest) (LedgerEntry, Account, error) {
	cfg, store, nowFn, err := s.snapshot()
	if err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if err := validateStrictID("owner_id", req.OwnerID, maxOwnerIDLen); err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if err := validateStrictID("idempotency_key", req.IdempotencyKey, maxKeyLen); err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if err := validateStrictID("reason", req.Reason, maxReasonLen); err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if req.Amount <= 0 || req.Amount > cfg.MaxSingleGrant {
		return LedgerEntry{}, Account{}, invalidInput("grant amount must be 1..=%d", cfg.MaxSingleGrant)
	}
	canonMeta, err := canonicalMetadataJSON(req.Metadata)
	if err != nil {
		return LedgerEntry{}, Account{}, err
	}
	return store.ApplyGrant(ctx, req, canonMeta, nowFn())
}

// Clawback idempotently revokes available credits (e.g. on refund or chargeback).
// Re-submitting the same IdempotencyKey returns the original LedgerEntry without double-applying.
func (s *Service) Clawback(ctx context.Context, req ClawbackRequest) (LedgerEntry, Account, error) {
	cfg, store, nowFn, err := s.snapshot()
	if err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if err := validateStrictID("owner_id", req.OwnerID, maxOwnerIDLen); err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if err := validateStrictID("idempotency_key", req.IdempotencyKey, maxKeyLen); err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if err := validateStrictID("reason", req.Reason, maxReasonLen); err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if req.Amount <= 0 || req.Amount > cfg.MaxSingleGrant {
		return LedgerEntry{}, Account{}, invalidInput("clawback amount must be 1..=%d", cfg.MaxSingleGrant)
	}
	canonMeta, err := canonicalMetadataJSON(req.Metadata)
	if err != nil {
		return LedgerEntry{}, Account{}, err
	}
	return store.ApplyClawback(ctx, req, canonMeta, nowFn())
}

// Debit idempotently deducts credits directly from an owner's available balance.
// Re-submitting the same IdempotencyKey returns the original LedgerEntry without double-charging.
func (s *Service) Debit(ctx context.Context, req DebitRequest) (LedgerEntry, Account, error) {
	cfg, store, nowFn, err := s.snapshot()
	if err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if err := validateStrictID("owner_id", req.OwnerID, maxOwnerIDLen); err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if err := validateStrictID("idempotency_key", req.IdempotencyKey, maxKeyLen); err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if err := validateStrictID("reason", req.Reason, maxReasonLen); err != nil {
		return LedgerEntry{}, Account{}, err
	}
	if req.Amount <= 0 || req.Amount > cfg.MaxSingleReservation {
		return LedgerEntry{}, Account{}, invalidInput("debit amount must be 1..=%d", cfg.MaxSingleReservation)
	}
	canonMeta, err := canonicalMetadataJSON(req.Metadata)
	if err != nil {
		return LedgerEntry{}, Account{}, err
	}
	return store.ApplyDebit(ctx, req, canonMeta, nowFn())
}

// Hold atomically reserves credits before executing an AI job.
//   - Returns HoldResult{Created: true} for a newly created hold.
//   - Returns HoldResult{Created: false} if an active Reserved hold already exists for
//     (OwnerID, IdempotencyKey) with identical parameters.
//   - Returns ErrInvalidHoldState if (OwnerID, IdempotencyKey) already reached a terminal state.
//   - Returns ErrInsufficientCredits (HTTP 402) when Available < Amount.
func (s *Service) Hold(ctx context.Context, req HoldRequest) (HoldResult, error) {
	cfg, store, nowFn, err := s.snapshot()
	if err != nil {
		return HoldResult{}, err
	}
	if err := validateStrictID("owner_id", req.OwnerID, maxOwnerIDLen); err != nil {
		return HoldResult{}, err
	}
	if err := validateStrictID("idempotency_key", req.IdempotencyKey, maxKeyLen); err != nil {
		return HoldResult{}, err
	}
	if req.MeterEventName == "" {
		req.MeterEventName = "ai_usage"
	}
	if err := validateStrictID("meter_event_name", req.MeterEventName, maxEventNameLen); err != nil {
		return HoldResult{}, err
	}
	if req.Amount <= 0 || req.Amount > cfg.MaxSingleReservation {
		return HoldResult{}, invalidInput("hold amount must be 1..=%d", cfg.MaxSingleReservation)
	}
	ttl := req.TTL
	if ttl == 0 {
		ttl = cfg.DefaultReservationTTL
	}
	if ttl < MinReservationTTL || ttl > MaxReservationTTL {
		return HoldResult{}, invalidInput("ttl must be %s..=%s", MinReservationTTL, MaxReservationTTL)
	}
	canonMeta, err := canonicalMetadataJSON(req.Metadata)
	if err != nil {
		return HoldResult{}, err
	}
	return store.CreateHold(ctx, req, canonMeta, ttl, nowFn())
}

// ExtendHold extends an active hold's TTL as a heartbeat for long-running AI jobs.
func (s *Service) ExtendHold(ctx context.Context, ownerID, holdID string, extraTTL time.Duration) (Hold, error) {
	_, store, nowFn, err := s.snapshot()
	if err != nil {
		return Hold{}, err
	}
	if err := validateStrictID("owner_id", ownerID, maxOwnerIDLen); err != nil {
		return Hold{}, err
	}
	if err := validateStrictID("hold_id", holdID, maxHoldIDLen); err != nil {
		return Hold{}, err
	}
	if extraTTL < MinReservationTTL || extraTTL > MaxReservationTTL {
		return Hold{}, invalidInput("extraTTL must be %s..=%s", MinReservationTTL, MaxReservationTTL)
	}
	return store.ExtendHold(ctx, ownerID, holdID, extraTTL, nowFn())
}

// Settle commits holdID for actualAmount (1..=hold.ReservedAmount), deducting actualAmount from
// Balance, releasing the full ReservedAmount from Reserved (returning any unused delta back to
// Available immediately), recording a LedgerEntry, and enqueuing a durable meter OutboxEvent.
func (s *Service) Settle(ctx context.Context, holdID string, actualAmount int64) (Hold, LedgerEntry, error) {
	if err := validateStrictID("hold_id", holdID, maxHoldIDLen); err != nil {
		return Hold{}, LedgerEntry{}, err
	}
	if actualAmount <= 0 {
		return Hold{}, LedgerEntry{}, invalidInput("actualAmount must be positive (use Release to cancel without charging)")
	}
	_, store, nowFn, err := s.snapshot()
	if err != nil {
		return Hold{}, LedgerEntry{}, err
	}
	amt := actualAmount
	return store.SettleHold(ctx, "", holdID, &amt, nowFn())
}

// SettleFull commits holdID for its entire reserved amount.
func (s *Service) SettleFull(ctx context.Context, holdID string) (Hold, LedgerEntry, error) {
	if err := validateStrictID("hold_id", holdID, maxHoldIDLen); err != nil {
		return Hold{}, LedgerEntry{}, err
	}
	_, store, nowFn, err := s.snapshot()
	if err != nil {
		return Hold{}, LedgerEntry{}, err
	}
	return store.SettleHold(ctx, "", holdID, nil, nowFn())
}

// SettleForOwner commits holdID for actualAmount while enforcing that holdID belongs to ownerID.
func (s *Service) SettleForOwner(ctx context.Context, ownerID, holdID string, actualAmount int64) (Hold, LedgerEntry, error) {
	if err := validateStrictID("owner_id", ownerID, maxOwnerIDLen); err != nil {
		return Hold{}, LedgerEntry{}, err
	}
	if err := validateStrictID("hold_id", holdID, maxHoldIDLen); err != nil {
		return Hold{}, LedgerEntry{}, err
	}
	if actualAmount <= 0 {
		return Hold{}, LedgerEntry{}, invalidInput("actualAmount must be positive (use ReleaseForOwner to cancel without charging)")
	}
	_, store, nowFn, err := s.snapshot()
	if err != nil {
		return Hold{}, LedgerEntry{}, err
	}
	amt := actualAmount
	return store.SettleHold(ctx, ownerID, holdID, &amt, nowFn())
}

// Release cancels an active hold on failure and returns the full reserved credits to Available.
// Idempotent on already-released or expired holds; returns ErrInvalidHoldState on settled holds.
func (s *Service) Release(ctx context.Context, holdID string) (Hold, error) {
	if err := validateStrictID("hold_id", holdID, maxHoldIDLen); err != nil {
		return Hold{}, err
	}
	_, store, nowFn, err := s.snapshot()
	if err != nil {
		return Hold{}, err
	}
	return store.ReleaseHold(ctx, "", holdID, nowFn())
}

// ReleaseForOwner cancels an active hold while enforcing ownerID ownership.
func (s *Service) ReleaseForOwner(ctx context.Context, ownerID, holdID string) (Hold, error) {
	if err := validateStrictID("owner_id", ownerID, maxOwnerIDLen); err != nil {
		return Hold{}, err
	}
	if err := validateStrictID("hold_id", holdID, maxHoldIDLen); err != nil {
		return Hold{}, err
	}
	_, store, nowFn, err := s.snapshot()
	if err != nil {
		return Hold{}, err
	}
	return store.ReleaseHold(ctx, ownerID, holdID, nowFn())
}

// ReleaseExpiredHolds sweeps up to limit expired in-flight holds and returns their credits to Available.
func (s *Service) ReleaseExpiredHolds(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, nil
	}
	if limit > 500 {
		limit = 500
	}
	_, store, nowFn, err := s.snapshot()
	if err != nil {
		return 0, err
	}
	return store.ReleaseExpiredHolds(ctx, limit, nowFn())
}

// FlushOutbox delivers pending meter outbox events via deliver with at-least-once semantics,
// fenced claim tokens, bounded per-event timeouts, exponential backoff, and dead-lettering.
func (s *Service) FlushOutbox(
	ctx context.Context,
	batchSize int,
	deliver func(context.Context, OutboxEvent) error,
) (FlushOutboxReport, error) {
	if deliver == nil {
		return FlushOutboxReport{}, invalidInput("deliver callback must not be nil")
	}
	if batchSize <= 0 {
		return FlushOutboxReport{}, nil
	}
	if batchSize > 200 {
		batchSize = 200
	}
	cfg, store, nowFn, err := s.snapshot()
	if err != nil {
		return FlushOutboxReport{}, err
	}

	return flushOutbox(ctx, cfg, store, nowFn, batchSize, deliver)
}

func flushOutbox(ctx context.Context, cfg Config, store Store, nowFn func() time.Time, batchSize int, deliver func(context.Context, OutboxEvent) error) (FlushOutboxReport, error) {
	var report FlushOutboxReport
	memStore, isMem := store.(*MemoryStore)

	remaining := batchSize
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return report, err
		}

		var (
			claimed      []ClaimedOutboxEvent
			deadLettered int
			err          error
		)
		if isMem {
			claimed, deadLettered, err = memStore.claimOutboxDetailed(ctx, 1, cfg.MaxOutboxAttempts, cfg.OutboxLease, nowFn())
		} else {
			claimed, err = store.ClaimOutbox(ctx, 1, cfg.MaxOutboxAttempts, cfg.OutboxLease, nowFn())
		}
		report.DeadLettered += deadLettered
		if err != nil {
			return report, err
		}
		if len(claimed) == 0 {
			break
		}

		for _, item := range claimed {
			if err := ctx.Err(); err != nil {
				return report, err
			}
			report.Claimed++
			remaining--

			sinkCtx, cancel := context.WithTimeout(ctx, cfg.OutboxSinkTimeout)
			message, failed := deliverSafely(sinkCtx, deliver, item.Event)
			cancel()

			if !failed {
				ok, err := store.CompleteOutbox(ctx, item.Event.ID, item.ClaimToken, nowFn())
				if err != nil {
					return report, err
				}
				if ok {
					report.Sent++
				} else {
					report.LostLease++
				}
				continue
			}

			dead, ok, err := store.FailOutbox(
				ctx,
				item.Event.ID,
				item.ClaimToken,
				message,
				cfg.MaxOutboxAttempts,
				cfg.OutboxBackoffBase,
				nowFn(),
			)
			if err != nil {
				return report, err
			}
			if !ok {
				report.LostLease++
			} else if dead {
				report.DeadLettered++
			} else {
				report.Failed++
			}
		}
	}
	return report, nil
}

// RedriveFailedOutbox re-queues a dead-lettered outbox event while preserving its EventKey.
func (s *Service) RedriveFailedOutbox(ctx context.Context, outboxID int64) (bool, error) {
	_, store, nowFn, err := s.snapshot()
	if err != nil {
		return false, err
	}
	return store.RedriveFailedOutbox(ctx, outboxID, nowFn())
}

// PendingOutboxCount returns the number of pending outbox events awaiting delivery.
func (s *Service) PendingOutboxCount(ctx context.Context) (int64, error) {
	_, store, _, err := s.snapshot()
	if err != nil {
		return 0, err
	}
	pending, _, err := store.OutboxCounts(ctx)
	return pending, err
}

// FailedOutboxCount returns the number of dead-lettered outbox events.
func (s *Service) FailedOutboxCount(ctx context.Context) (int64, error) {
	_, store, _, err := s.snapshot()
	if err != nil {
		return 0, err
	}
	_, failed, err := store.OutboxCounts(ctx)
	return failed, err
}

func validateStrictID(label, value string, maxLen int) error {
	if value == "" || len(value) > maxLen {
		return invalidInput("%s must be 1..=%d bytes", label, maxLen)
	}
	if strings.TrimSpace(value) != value {
		return invalidInput("%s must not have leading/trailing whitespace", label)
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return invalidInput("%s must not contain control characters", label)
		}
	}
	return nil
}

// marshalMetadata converts failures in caller-provided JSON marshalers into input errors.
func marshalMetadata(meta map[string]any) (data []byte, err error) {
	defer func() {
		if recover() != nil {
			data = nil
			err = invalidInput("invalid metadata JSON: marshaler panicked")
		}
	}()
	data, err = json.Marshal(meta)
	if err != nil {
		return nil, invalidInput("invalid metadata JSON: %v", err)
	}
	return data, nil
}

// canonicalMetadataJSON serializes a metadata map deterministically (encoding/json sorts map keys).
func canonicalMetadataJSON(meta map[string]any) (string, error) {
	if len(meta) == 0 {
		return "{}", nil
	}
	b, err := marshalMetadata(meta)
	if err != nil {
		return "", err
	}
	if len(b) > maxMetadataSize {
		return "", invalidInput("metadata exceeds %d bytes", maxMetadataSize)
	}
	return string(b), nil
}

func decodeCanonicalMetadata(canonicalMeta string, fallback map[string]any) (map[string]any, error) {
	if canonicalMeta != "" {
		if canonicalMeta == "{}" {
			return nil, nil
		}
		dec := json.NewDecoder(strings.NewReader(canonicalMeta))
		dec.UseNumber()
		var out map[string]any
		if err := dec.Decode(&out); err != nil {
			return nil, invalidInput("invalid metadata JSON: %v", err)
		}
		if len(out) == 0 {
			return nil, nil
		}
		return out, nil
	}
	return cloneMetadataChecked(fallback)
}

func cloneMetadataChecked(meta map[string]any) (map[string]any, error) {
	if len(meta) == 0 {
		return nil, nil
	}
	b, err := marshalMetadata(meta)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var out map[string]any
	if err := dec.Decode(&out); err != nil {
		return nil, invalidInput("invalid metadata JSON: %v", err)
	}
	return out, nil
}

// cloneMetadata copies already-normalized metadata from stored records.
func cloneMetadata(meta map[string]any) map[string]any {
	out, _ := cloneMetadataChecked(meta)
	return out
}

func deliverSafely(ctx context.Context, deliver func(context.Context, OutboxEvent) error, ev OutboxEvent) (message string, failed bool) {
	defer func() {
		if r := recover(); r != nil {
			message, failed = "deliver panicked", true
			if detail, ok := r.(string); ok {
				message = sanitizeError("deliver panicked: " + detail)
			}
		}
	}()
	// Error() is caller-provided code too, including on typed-nil errors.
	if err := deliver(ctx, ev); err != nil {
		return sanitizeError(err.Error()), true
	}
	return "", false
}

func sanitizeError(msg string) string {
	var b strings.Builder
	count := 0
	for _, r := range msg {
		if count >= maxLastErrChars {
			break
		}
		if unicode.IsControl(r) {
			b.WriteByte(' ')
		} else {
			b.WriteRune(r)
		}
		count++
	}
	return b.String()
}
