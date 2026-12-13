package aicredits

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

type ledgerOpRecord struct {
	entry         LedgerEntry
	canonicalMeta string
	allowPartial  bool
}

type holdKey struct {
	ownerID        string
	idempotencyKey string
}

type storedHold struct {
	hold          Hold
	canonicalMeta string
	originalTTL   time.Duration
	settleEntryID string
}

type storedOutbox struct {
	event      OutboxEvent
	claimToken string
}

// MemoryStore is a race-free, atomic in-memory Store implementation suitable for tests,
// local development, and single-node deployments.
type MemoryStore struct {
	mu              sync.Mutex
	accounts        map[string]*Account
	ledgerByKey     map[string]ledgerOpRecord
	ledgerByID      map[string]LedgerEntry
	ledgerByOwner   map[string][]string
	holdsByID       map[string]*storedHold
	activeHolds     map[string]*storedHold
	holdsByOwnerKey map[holdKey]string
	outboxSeq       int64
	outbox          map[int64]*storedOutbox
	pendingOutbox   map[int64]*storedOutbox
	failedOutbox    map[int64]*storedOutbox
}

// NewMemoryStore creates an empty race-free MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		accounts:        make(map[string]*Account),
		ledgerByKey:     make(map[string]ledgerOpRecord),
		ledgerByID:      make(map[string]LedgerEntry),
		ledgerByOwner:   make(map[string][]string),
		holdsByID:       make(map[string]*storedHold),
		activeHolds:     make(map[string]*storedHold),
		holdsByOwnerKey: make(map[holdKey]string),
		outbox:          make(map[int64]*storedOutbox),
		pendingOutbox:   make(map[int64]*storedOutbox),
		failedOutbox:    make(map[int64]*storedOutbox),
	}
}

func (m *MemoryStore) accountLocked(ownerID string) Account {
	acct, ok := m.accounts[ownerID]
	if !ok {
		return Account{OwnerID: ownerID}
	}
	return Account{
		OwnerID:   acct.OwnerID,
		Balance:   acct.Balance,
		Reserved:  acct.Reserved,
		Available: acct.Balance - acct.Reserved,
	}
}

func (m *MemoryStore) ensureAccountLocked(ownerID string) *Account {
	acct, ok := m.accounts[ownerID]
	if !ok {
		acct = &Account{OwnerID: ownerID}
		m.accounts[ownerID] = acct
	}
	return acct
}

func (m *MemoryStore) recordLedgerLocked(entry LedgerEntry, idemKey, canonicalMeta string, allowPartial bool) {
	m.ledgerByID[entry.ID] = entry
	m.ledgerByOwner[entry.OwnerID] = append(m.ledgerByOwner[entry.OwnerID], entry.ID)
	if idemKey != "" {
		m.ledgerByKey[idemKey] = ledgerOpRecord{
			entry:         entry,
			canonicalMeta: canonicalMeta,
			allowPartial:  allowPartial,
		}
	}
}

func (m *MemoryStore) Account(_ context.Context, ownerID string) (Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.accountLocked(ownerID), nil
}

func (m *MemoryStore) Ledger(_ context.Context, ownerID string) ([]LedgerEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ids := m.ledgerByOwner[ownerID]
	out := make([]LedgerEntry, 0, len(ids))
	for _, id := range ids {
		e := m.ledgerByID[id]
		e.Metadata = cloneMetadata(e.Metadata)
		out = append(out, e)
	}
	return out, nil
}

func (m *MemoryStore) ApplyGrant(_ context.Context, req GrantRequest, canonicalMeta string, now time.Time) (LedgerEntry, Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if prev, exists := m.ledgerByKey[req.IdempotencyKey]; exists {
		if prev.entry.Type != EntryGrant ||
			prev.entry.OwnerID != req.OwnerID ||
			prev.entry.RequestedAmount != req.Amount ||
			prev.entry.Reason != req.Reason ||
			prev.canonicalMeta != canonicalMeta {
			return LedgerEntry{}, Account{}, ErrIdempotencyConflict
		}
		entry := prev.entry
		entry.Metadata = cloneMetadata(entry.Metadata)
		return entry, m.accountLocked(req.OwnerID), nil
	}

	acct := m.ensureAccountLocked(req.OwnerID)
	if acct.Balance > MaxAccountBalance-req.Amount {
		return LedgerEntry{}, Account{}, ErrBalanceCapacityExceeded
	}
	metadata, err := decodeCanonicalMetadata(canonicalMeta, req.Metadata)
	if err != nil {
		return LedgerEntry{}, Account{}, err
	}
	acct.Balance += req.Amount
	acct.Available = acct.Balance - acct.Reserved

	entry := LedgerEntry{
		ID:              "led_" + strings.ReplaceAll(uuid.NewString(), "-", ""),
		OwnerID:         req.OwnerID,
		IdempotencyKey:  req.IdempotencyKey,
		Type:            EntryGrant,
		Amount:          req.Amount,
		RequestedAmount: req.Amount,
		Reason:          req.Reason,
		Metadata:        metadata,
		BalanceAfter:    acct.Balance,
		CreatedAt:       now,
	}
	m.recordLedgerLocked(entry, req.IdempotencyKey, canonicalMeta, false)
	entry.Metadata = cloneMetadata(entry.Metadata)
	return entry, m.accountLocked(req.OwnerID), nil
}

func (m *MemoryStore) ApplyClawback(_ context.Context, req ClawbackRequest, canonicalMeta string, now time.Time) (LedgerEntry, Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if prev, exists := m.ledgerByKey[req.IdempotencyKey]; exists {
		if prev.entry.Type != EntryClawback ||
			prev.entry.OwnerID != req.OwnerID ||
			prev.entry.RequestedAmount != req.Amount ||
			prev.entry.Reason != req.Reason ||
			prev.canonicalMeta != canonicalMeta ||
			prev.allowPartial != req.AllowPartial {
			return LedgerEntry{}, Account{}, ErrIdempotencyConflict
		}
		entry := prev.entry
		entry.Metadata = cloneMetadata(entry.Metadata)
		return entry, m.accountLocked(req.OwnerID), nil
	}

	acct := m.ensureAccountLocked(req.OwnerID)
	avail := acct.Balance - acct.Reserved
	var deduct int64
	if req.AllowPartial {
		if avail >= req.Amount {
			deduct = req.Amount
		} else {
			deduct = avail
		}
	} else {
		if avail < req.Amount {
			return LedgerEntry{}, Account{}, ErrInsufficientCredits
		}
		deduct = req.Amount
	}

	metadata, err := decodeCanonicalMetadata(canonicalMeta, req.Metadata)
	if err != nil {
		return LedgerEntry{}, Account{}, err
	}
	acct.Balance -= deduct
	acct.Available = acct.Balance - acct.Reserved

	entry := LedgerEntry{
		ID:              "led_" + strings.ReplaceAll(uuid.NewString(), "-", ""),
		OwnerID:         req.OwnerID,
		IdempotencyKey:  req.IdempotencyKey,
		Type:            EntryClawback,
		Amount:          -deduct,
		RequestedAmount: req.Amount,
		Reason:          req.Reason,
		Metadata:        metadata,
		BalanceAfter:    acct.Balance,
		CreatedAt:       now,
	}
	m.recordLedgerLocked(entry, req.IdempotencyKey, canonicalMeta, req.AllowPartial)
	entry.Metadata = cloneMetadata(entry.Metadata)
	return entry, m.accountLocked(req.OwnerID), nil
}

func (m *MemoryStore) ApplyDebit(_ context.Context, req DebitRequest, canonicalMeta string, now time.Time) (LedgerEntry, Account, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if prev, exists := m.ledgerByKey[req.IdempotencyKey]; exists {
		if prev.entry.Type != EntryDebit ||
			prev.entry.OwnerID != req.OwnerID ||
			prev.entry.RequestedAmount != req.Amount ||
			prev.entry.Reason != req.Reason ||
			prev.canonicalMeta != canonicalMeta {
			return LedgerEntry{}, Account{}, ErrIdempotencyConflict
		}
		entry := prev.entry
		entry.Metadata = cloneMetadata(entry.Metadata)
		return entry, m.accountLocked(req.OwnerID), nil
	}

	acct := m.ensureAccountLocked(req.OwnerID)
	if acct.Balance-acct.Reserved < req.Amount {
		return LedgerEntry{}, Account{}, ErrInsufficientCredits
	}
	metadata, err := decodeCanonicalMetadata(canonicalMeta, req.Metadata)
	if err != nil {
		return LedgerEntry{}, Account{}, err
	}
	acct.Balance -= req.Amount
	acct.Available = acct.Balance - acct.Reserved

	entry := LedgerEntry{
		ID:              "led_" + strings.ReplaceAll(uuid.NewString(), "-", ""),
		OwnerID:         req.OwnerID,
		IdempotencyKey:  req.IdempotencyKey,
		Type:            EntryDebit,
		Amount:          -req.Amount,
		RequestedAmount: req.Amount,
		Reason:          req.Reason,
		Metadata:        metadata,
		BalanceAfter:    acct.Balance,
		CreatedAt:       now,
	}
	m.recordLedgerLocked(entry, req.IdempotencyKey, canonicalMeta, false)
	entry.Metadata = cloneMetadata(entry.Metadata)
	return entry, m.accountLocked(req.OwnerID), nil
}

func (m *MemoryStore) expireHoldIfDueLocked(stored *storedHold, now time.Time) bool {
	if stored.hold.Status != HoldReserved || stored.hold.ExpiresAt.After(now) {
		return false
	}
	acct := m.ensureAccountLocked(stored.hold.OwnerID)
	if acct.Reserved >= stored.hold.ReservedAmount {
		acct.Reserved -= stored.hold.ReservedAmount
	} else {
		acct.Reserved = 0
	}
	acct.Available = acct.Balance - acct.Reserved

	fin := now
	stored.hold.Status = HoldExpired
	stored.hold.FinalizedAt = &fin
	stored.hold.UpdatedAt = now
	delete(m.activeHolds, stored.hold.ID)
	return true
}

func (m *MemoryStore) CreateHold(_ context.Context, req HoldRequest, canonicalMeta string, ttl time.Duration, now time.Time) (HoldResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	hk := holdKey{ownerID: req.OwnerID, idempotencyKey: req.IdempotencyKey}
	if existingID, exists := m.holdsByOwnerKey[hk]; exists {
		stored := m.holdsByID[existingID]
		// Check parameter parity against original hold request (ReservedAmount, MeterEventName, canonicalMeta, TTL).
		if stored.hold.ReservedAmount != req.Amount {
			return HoldResult{}, ErrIdempotencyConflict
		}
		if stored.hold.MeterEventName != req.MeterEventName || stored.canonicalMeta != canonicalMeta {
			return HoldResult{}, ErrIdempotencyConflict
		}
		if stored.originalTTL > 0 && ttl > 0 && stored.originalTTL != ttl {
			return HoldResult{}, ErrIdempotencyConflict
		}
		m.expireHoldIfDueLocked(stored, now)
		if stored.hold.Status != HoldReserved {
			return HoldResult{}, &Error{
				Kind:    ErrKindInvalidHoldState,
				Message: fmt.Sprintf("invalid hold state transition from %q", stored.hold.Status),
			}
		}
		return HoldResult{Hold: cloneHold(stored.hold), Created: false}, nil
	}

	acct := m.ensureAccountLocked(req.OwnerID)
	if acct.Balance-acct.Reserved < req.Amount {
		return HoldResult{}, ErrInsufficientCredits
	}
	metadata, err := decodeCanonicalMetadata(canonicalMeta, req.Metadata)
	if err != nil {
		return HoldResult{}, err
	}
	acct.Reserved += req.Amount
	acct.Available = acct.Balance - acct.Reserved

	holdID := "res_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	hold := Hold{
		ID:             holdID,
		OwnerID:        req.OwnerID,
		IdempotencyKey: req.IdempotencyKey,
		Amount:         req.Amount,
		ReservedAmount: req.Amount,
		Status:         HoldReserved,
		MeterEventName: req.MeterEventName,
		Metadata:       metadata,
		ExpiresAt:      now.Add(ttl),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	stored := &storedHold{
		hold:          hold,
		canonicalMeta: canonicalMeta,
		originalTTL:   ttl,
	}
	m.holdsByID[holdID] = stored
	m.activeHolds[holdID] = stored
	m.holdsByOwnerKey[hk] = holdID

	return HoldResult{Hold: cloneHold(hold), Created: true}, nil
}

func (m *MemoryStore) GetHold(_ context.Context, holdID string) (Hold, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	stored, ok := m.holdsByID[holdID]
	if !ok {
		return Hold{}, false, nil
	}
	return cloneHold(stored.hold), true, nil
}

func (m *MemoryStore) ExtendHold(_ context.Context, ownerID, holdID string, extraTTL time.Duration, now time.Time) (Hold, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	stored, ok := m.holdsByID[holdID]
	if !ok || stored.hold.OwnerID != ownerID {
		return Hold{}, ErrNotFound
	}
	m.expireHoldIfDueLocked(stored, now)
	if stored.hold.Status != HoldReserved {
		return Hold{}, &Error{
			Kind:    ErrKindInvalidHoldState,
			Message: fmt.Sprintf("invalid hold state transition from %q", stored.hold.Status),
		}
	}
	candidate := now.Add(extraTTL)
	if candidate.After(stored.hold.ExpiresAt) {
		stored.hold.ExpiresAt = candidate
	}
	stored.hold.UpdatedAt = now
	return cloneHold(stored.hold), nil
}

func (m *MemoryStore) SettleHold(_ context.Context, ownerID, holdID string, actualAmount *int64, now time.Time) (Hold, LedgerEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	stored, ok := m.holdsByID[holdID]
	if !ok || (ownerID != "" && stored.hold.OwnerID != ownerID) {
		return Hold{}, LedgerEntry{}, ErrNotFound
	}

	m.expireHoldIfDueLocked(stored, now)
	switch stored.hold.Status {
	case HoldSettled:
		want := stored.hold.ReservedAmount
		if actualAmount != nil {
			want = *actualAmount
		}
		if want != stored.hold.Amount {
			return Hold{}, LedgerEntry{}, ErrIdempotencyConflict
		}
		entry := m.ledgerByID[stored.settleEntryID]
		entry.Metadata = cloneMetadata(entry.Metadata)
		return cloneHold(stored.hold), entry, nil
	case HoldReleased, HoldExpired:
		return Hold{}, LedgerEntry{}, &Error{
			Kind:    ErrKindInvalidHoldState,
			Message: fmt.Sprintf("invalid hold state transition from %q", stored.hold.Status),
		}
	}

	reservedAmount := stored.hold.ReservedAmount
	chargeAmount := reservedAmount
	if actualAmount != nil {
		chargeAmount = *actualAmount
	}
	if chargeAmount <= 0 || chargeAmount > reservedAmount {
		return Hold{}, LedgerEntry{}, invalidInput("actualAmount (%d) must be 1..=%d", chargeAmount, reservedAmount)
	}

	acct := m.ensureAccountLocked(stored.hold.OwnerID)
	if acct.Balance < chargeAmount || acct.Reserved < reservedAmount {
		return Hold{}, LedgerEntry{}, &Error{Kind: ErrKindInvalidConfig, Message: "credit account invariant violation during settle"}
	}

	// Partial settlement: deduct actual charge from balance and release the entire original hold from reserved.
	// Unused (reservedAmount - chargeAmount) immediately returns to Available = Balance - Reserved.
	acct.Balance -= chargeAmount
	acct.Reserved -= reservedAmount
	acct.Available = acct.Balance - acct.Reserved

	fin := now
	stored.hold.Amount = chargeAmount
	stored.hold.Status = HoldSettled
	stored.hold.FinalizedAt = &fin
	stored.hold.UpdatedAt = now
	delete(m.activeHolds, holdID)

	entry := LedgerEntry{
		ID:              "led_" + strings.ReplaceAll(uuid.NewString(), "-", ""),
		OwnerID:         stored.hold.OwnerID,
		Type:            EntrySettle,
		Amount:          -chargeAmount,
		RequestedAmount: reservedAmount,
		Reason:          stored.hold.MeterEventName,
		Metadata:        cloneMetadata(stored.hold.Metadata),
		HoldID:          stored.hold.ID,
		BalanceAfter:    acct.Balance,
		CreatedAt:       now,
	}
	stored.settleEntryID = entry.ID
	m.recordLedgerLocked(entry, "", "", false)

	// Enqueue durable meter outbox event atomically alongside settlement.
	m.outboxSeq++
	ev := OutboxEvent{
		ID:            m.outboxSeq,
		HoldID:        stored.hold.ID,
		EventKey:      stored.hold.ID,
		OwnerID:       stored.hold.OwnerID,
		EventName:     stored.hold.MeterEventName,
		Amount:        chargeAmount,
		Metadata:      cloneMetadata(stored.hold.Metadata),
		CommittedAt:   now,
		Status:        OutboxPending,
		Attempts:      0,
		NextAttemptAt: now,
	}
	outRow := &storedOutbox{event: ev}
	m.outbox[ev.ID] = outRow
	m.pendingOutbox[ev.ID] = outRow

	entry.Metadata = cloneMetadata(entry.Metadata)
	return cloneHold(stored.hold), entry, nil
}

func (m *MemoryStore) ReleaseHold(_ context.Context, ownerID, holdID string, now time.Time) (Hold, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	stored, ok := m.holdsByID[holdID]
	if !ok || (ownerID != "" && stored.hold.OwnerID != ownerID) {
		return Hold{}, ErrNotFound
	}

	m.expireHoldIfDueLocked(stored, now)
	switch stored.hold.Status {
	case HoldReleased, HoldExpired:
		return cloneHold(stored.hold), nil
	case HoldSettled:
		return Hold{}, &Error{
			Kind:    ErrKindInvalidHoldState,
			Message: `invalid hold state transition from "settled"`,
		}
	}

	acct := m.ensureAccountLocked(stored.hold.OwnerID)
	if acct.Reserved < stored.hold.ReservedAmount {
		return Hold{}, &Error{Kind: ErrKindInvalidConfig, Message: "credit account invariant violation during release"}
	}
	acct.Reserved -= stored.hold.ReservedAmount
	acct.Available = acct.Balance - acct.Reserved

	fin := now
	stored.hold.Status = HoldReleased
	stored.hold.FinalizedAt = &fin
	stored.hold.UpdatedAt = now
	delete(m.activeHolds, holdID)
	return cloneHold(stored.hold), nil
}

func (m *MemoryStore) ReleaseExpiredHolds(_ context.Context, limit int, now time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var candidates []*storedHold
	for _, h := range m.activeHolds {
		if h.hold.Status == HoldReserved && !h.hold.ExpiresAt.After(now) {
			candidates = append(candidates, h)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].hold.ExpiresAt.Equal(candidates[j].hold.ExpiresAt) {
			return candidates[i].hold.ExpiresAt.Before(candidates[j].hold.ExpiresAt)
		}
		return candidates[i].hold.ID < candidates[j].hold.ID
	})

	released := 0
	for _, stored := range candidates {
		if released >= limit {
			break
		}
		acct := m.ensureAccountLocked(stored.hold.OwnerID)
		if acct.Reserved < stored.hold.ReservedAmount {
			continue
		}
		acct.Reserved -= stored.hold.ReservedAmount
		acct.Available = acct.Balance - acct.Reserved

		fin := now
		stored.hold.Status = HoldExpired
		stored.hold.FinalizedAt = &fin
		stored.hold.UpdatedAt = now
		delete(m.activeHolds, stored.hold.ID)
		released++
	}
	return released, nil
}

func (m *MemoryStore) ClaimOutbox(ctx context.Context, batchSize, maxAttempts int, lease time.Duration, now time.Time) ([]ClaimedOutboxEvent, error) {
	claimed, _, err := m.claimOutboxDetailed(ctx, batchSize, maxAttempts, lease, now)
	return claimed, err
}

func (m *MemoryStore) claimOutboxDetailed(_ context.Context, batchSize, maxAttempts int, lease time.Duration, now time.Time) ([]ClaimedOutboxEvent, int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	var ready []*storedOutbox
	deadLettered := 0
	for id, row := range m.pendingOutbox {
		if row.event.Status != OutboxPending {
			delete(m.pendingOutbox, id)
			continue
		}
		if row.event.NextAttemptAt.After(now) {
			continue
		}
		if row.event.Attempts >= maxAttempts {
			// Dead-letter abandoned claims whose lease expired after reaching maxAttempts
			// so they do not stay permanently pending and unredrivable.
			row.event.Status = OutboxFailed
			row.claimToken = ""
			if row.event.LastError == "" {
				row.event.LastError = "lease expired after max attempts without completion"
			}
			delete(m.pendingOutbox, id)
			m.failedOutbox[id] = row
			deadLettered++
			continue
		}
		ready = append(ready, row)
	}
	sort.Slice(ready, func(i, j int) bool {
		if !ready[i].event.NextAttemptAt.Equal(ready[j].event.NextAttemptAt) {
			return ready[i].event.NextAttemptAt.Before(ready[j].event.NextAttemptAt)
		}
		return ready[i].event.ID < ready[j].event.ID
	})
	if len(ready) > batchSize {
		ready = ready[:batchSize]
	}

	claimed := make([]ClaimedOutboxEvent, 0, len(ready))
	for _, row := range ready {
		token := strings.ReplaceAll(uuid.NewString(), "-", "")
		row.claimToken = token
		row.event.Attempts++
		row.event.NextAttemptAt = now.Add(lease)
		ev := row.event
		ev.Metadata = cloneMetadata(ev.Metadata)
		claimed = append(claimed, ClaimedOutboxEvent{Event: ev, ClaimToken: token})
	}
	return claimed, deadLettered, nil
}

func (m *MemoryStore) CompleteOutbox(_ context.Context, id int64, claimToken string, now time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.pendingOutbox[id]
	if !ok || row.event.Status != OutboxPending || row.claimToken != claimToken {
		return false, nil
	}
	sent := now
	row.event.Status = OutboxSent
	row.event.SentAt = &sent
	row.event.LastError = ""
	row.claimToken = ""
	delete(m.pendingOutbox, id)
	delete(m.outbox, id)
	return true, nil
}

func (m *MemoryStore) FailOutbox(_ context.Context, id int64, claimToken, errMsg string, maxAttempts int, backoffBase time.Duration, now time.Time) (bool, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.pendingOutbox[id]
	if !ok || row.event.Status != OutboxPending || row.claimToken != claimToken {
		return false, false, nil
	}
	row.claimToken = ""
	row.event.LastError = errMsg
	if row.event.Attempts >= maxAttempts {
		row.event.Status = OutboxFailed
		delete(m.pendingOutbox, id)
		m.failedOutbox[id] = row
		return true, true, nil
	}
	delay := backoffBase
	for i := 1; i < row.event.Attempts; i++ {
		if delay >= maxBackoff/2 {
			delay = maxBackoff
			break
		}
		delay *= 2
	}
	if delay > maxBackoff {
		delay = maxBackoff
	}
	row.event.NextAttemptAt = now.Add(delay)
	return false, true, nil
}

func (m *MemoryStore) RedriveFailedOutbox(_ context.Context, id int64, now time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.failedOutbox[id]
	if !ok || row.event.Status != OutboxFailed {
		return false, nil
	}
	row.event.Status = OutboxPending
	row.event.Attempts = 0
	row.event.NextAttemptAt = now
	row.claimToken = ""
	delete(m.failedOutbox, id)
	m.pendingOutbox[id] = row
	return true, nil
}

func (m *MemoryStore) OutboxCounts(_ context.Context) (pending int64, failed int64, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return int64(len(m.pendingOutbox)), int64(len(m.failedOutbox)), nil
}

func cloneHold(h Hold) Hold {
	h.Metadata = cloneMetadata(h.Metadata)
	if h.FinalizedAt != nil {
		t := *h.FinalizedAt
		h.FinalizedAt = &t
	}
	return h
}
