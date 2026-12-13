package aicredits

import (
	"context"
	"testing"
	"time"
)

type w9PanicMarshaler struct{}

func (w9PanicMarshaler) MarshalJSON() ([]byte, error) {
	panic("metadata marshal failure")
}

func TestW9MetadataFailureIsAtomic(t *testing.T) {
	cases := []struct {
		name  string
		value any
	}{
		{"panicking", w9PanicMarshaler{}},
		{"unsupported", make(chan struct{})},
	}
	for _, op := range []string{"ApplyGrant", "ApplyClawback", "ApplyDebit", "CreateHold"} {
		for _, tc := range cases {
			t.Run(op+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				now := time.Unix(1700000000, 0).UTC()
				m := NewMemoryStore()
				_, _, err := m.ApplyGrant(ctx, GrantRequest{
					OwnerID: "owner", IdempotencyKey: "seed", Amount: 100,
				}, "{}", now)
				if err != nil {
					t.Fatal(err)
				}
				_, err = m.CreateHold(ctx, HoldRequest{
					OwnerID: "owner", IdempotencyKey: "reserved", Amount: 20,
				}, "{}", time.Hour, now)
				if err != nil {
					t.Fatal(err)
				}

				meta := map[string]any{"bad": tc.value}
				switch op {
				case "ApplyGrant":
					_, _, err = m.ApplyGrant(ctx, GrantRequest{
						OwnerID: "owner", IdempotencyKey: "bad", Amount: 10, Metadata: meta,
					}, "", now)
				case "ApplyClawback":
					_, _, err = m.ApplyClawback(ctx, ClawbackRequest{
						OwnerID: "owner", IdempotencyKey: "bad", Amount: 10, Metadata: meta,
					}, "", now)
				case "ApplyDebit":
					_, _, err = m.ApplyDebit(ctx, DebitRequest{
						OwnerID: "owner", IdempotencyKey: "bad", Amount: 10, Metadata: meta,
					}, "", now)
				case "CreateHold":
					_, err = m.CreateHold(ctx, HoldRequest{
						OwnerID: "owner", IdempotencyKey: "bad", Amount: 10, Metadata: meta,
					}, "", time.Hour, now)
				}
				if err == nil {
					t.Error("invalid metadata was accepted")
				}
				m.mu.Lock()
				defer m.mu.Unlock()
				acct := m.accountLocked("owner")
				if acct.Balance != 100 || acct.Reserved != 20 || acct.Available != 80 {
					t.Errorf("account changed: balance=%d reserved=%d available=%d", acct.Balance, acct.Reserved, acct.Available)
				}
				if len(m.ledgerByKey) != 1 || len(m.holdsByID) != 1 || len(m.activeHolds) != 1 || len(m.holdsByOwnerKey) != 1 {
					t.Error("failed request created a ledger entry or hold")
				}
			})
		}
	}
}

func TestW9CanonicalMetadataRecoversMarshalPanic(t *testing.T) {
	_, err := canonicalMetadataJSON(map[string]any{"bad": w9PanicMarshaler{}})
	if err == nil {
		t.Fatal("expected metadata validation error")
	}
}

type w9DeliveryError struct {
	message string
}

func (e *w9DeliveryError) Error() string {
	if e == nil {
		panic("nil delivery error receiver")
	}
	return e.message
}

// w9Outbox supplies two claims and records the outcome of each delivery.
// T is inferred from MemoryStore.ClaimOutbox's claim type.
type w9Outbox[T any] struct {
	*MemoryStore
	failures  []string
	completed int
}

func newW9Outbox[T any](_ func(context.Context, int, int, time.Duration, time.Time) ([]T, error)) *w9Outbox[T] {
	return &w9Outbox[T]{MemoryStore: NewMemoryStore()}
}

func (s *w9Outbox[T]) ClaimOutbox(context.Context, int, int, time.Duration, time.Time) ([]T, error) {
	return make([]T, 2), nil
}

func (s *w9Outbox[T]) FailOutbox(_ context.Context, _ int64, _ string, message string, _ int, _ time.Duration, _ time.Time) (bool, bool, error) {
	s.failures = append(s.failures, message)
	return false, true, nil
}

func (s *w9Outbox[T]) CompleteOutbox(context.Context, int64, string, time.Time) (bool, error) {
	s.completed++
	return true, nil
}

func TestW9FlushOutboxTypedNilErrorContinuesBatch(t *testing.T) {
	store := newW9Outbox(NewMemoryStore().ClaimOutbox)
	cfg := Config{
		MaxOutboxAttempts: 3,
		OutboxLease:       time.Minute,
		OutboxSinkTimeout: time.Second,
		OutboxBackoffBase: time.Second,
	}
	now := func() time.Time { return time.Unix(1700000000, 0).UTC() }
	calls := 0
	deliver := func(context.Context, OutboxEvent) error {
		calls++
		if calls == 1 {
			var err *w9DeliveryError
			return err
		}
		if len(store.failures) != 1 {
			t.Error("first delivery was not marked failed before the next delivery")
		}
		return nil
	}

	report, err := flushOutbox(context.Background(), cfg, store, now, 2, deliver)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 2 || store.completed != 1 {
		t.Fatalf("deliveries=%d completed=%d, want 2 and 1", calls, store.completed)
	}
	if len(store.failures) != 1 || store.failures[0] == "" {
		t.Fatalf("expected one recorded failure with a message, got %q", store.failures)
	}
	if report.Claimed != 2 || report.Failed != 1 || report.Sent != 1 || report.DeadLettered != 0 || report.LostLease != 0 {
		t.Fatalf("unexpected outbox report: %+v", report)
	}
}
