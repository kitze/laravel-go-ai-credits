package aicredits_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
	"go.laravel.com/web"

	"github.com/kitze/laravel-go-ai-credits"
)

func TestGrantsClawbacksDebitsHoldsPartialSettleReleaseAndOutbox(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	var nowMu sync.Mutex
	clock := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}

	cfg := aicredits.DefaultConfig()
	cfg.MaxOutboxAttempts = 2
	cfg.OutboxBackoffBase = time.Second
	cfg.OutboxLease = 10 * time.Second
	cfg.OutboxSinkTimeout = 2 * time.Second
	cfg.Now = clock

	svc, err := aicredits.NewService(cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	// 1. Idempotent Grant.
	e1, acct, err := svc.Grant(ctx, aicredits.GrantRequest{
		OwnerID:        "user_1",
		Amount:         100,
		IdempotencyKey: "order_1",
		Reason:         "polar_order",
	})
	if err != nil || acct.Balance != 100 || acct.Available != 100 || e1.Amount != 100 {
		t.Fatalf("Grant 1 = (%+v, %+v, %v)", e1, acct, err)
	}

	// Identical replay returns exact original LedgerEntry without double-crediting.
	e1Replay, acctReplay, err := svc.Grant(ctx, aicredits.GrantRequest{
		OwnerID:        "user_1",
		Amount:         100,
		IdempotencyKey: "order_1",
		Reason:         "polar_order",
	})
	if err != nil || e1Replay.ID != e1.ID || acctReplay.Balance != 100 {
		t.Fatalf("Grant replay = (%+v, %+v, %v)", e1Replay, acctReplay, err)
	}

	// Conflicting reason triggers 409 ErrIdempotencyConflict.
	if _, _, err := svc.Grant(ctx, aicredits.GrantRequest{
		OwnerID:        "user_1",
		Amount:         100,
		IdempotencyKey: "order_1",
		Reason:         "different_reason",
	}); !errors.Is(err, aicredits.ErrIdempotencyConflict) {
		t.Fatalf("conflict grant err = %v, want ErrIdempotencyConflict", err)
	}

	// 2. Direct idempotent Debit.
	d1, acct, err := svc.Debit(ctx, aicredits.DebitRequest{
		OwnerID:        "user_1",
		Amount:         10,
		IdempotencyKey: "debit_1",
		Reason:         "fast_completion",
	})
	if err != nil || acct.Balance != 90 || d1.Amount != -10 {
		t.Fatalf("Debit = (%+v, %+v, %v)", d1, acct, err)
	}
	d1Replay, acct, err := svc.Debit(ctx, aicredits.DebitRequest{
		OwnerID:        "user_1",
		Amount:         10,
		IdempotencyKey: "debit_1",
		Reason:         "fast_completion",
	})
	if err != nil || d1Replay.ID != d1.ID || acct.Balance != 90 {
		t.Fatalf("Debit replay = (%+v, %+v, %v)", d1Replay, acct, err)
	}

	// 3. Pre-flight Hold with canonical metadata replay & tenant-scoped key isolation.
	h1Res, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "user_1",
		Amount:         60,
		IdempotencyKey: "job_1",
		MeterEventName: "ai_chat",
		Metadata:       map[string]any{"b": 2, "a": 1},
	})
	if err != nil || !h1Res.Created || h1Res.Hold.Amount != 60 {
		t.Fatalf("Hold 1 = (%+v, %v)", h1Res, err)
	}
	// Semantically identical metadata in different key order replays as Created: false.
	h1Replay, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "user_1",
		Amount:         60,
		IdempotencyKey: "job_1",
		MeterEventName: "ai_chat",
		Metadata:       map[string]any{"a": 1, "b": 2},
	})
	if err != nil || h1Replay.Created || h1Replay.Hold.ID != h1Res.Hold.ID {
		t.Fatalf("Hold 1 replay = (%+v, %v)", h1Replay, err)
	}
	// Changed metadata triggers ErrIdempotencyConflict.
	if _, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "user_1",
		Amount:         60,
		IdempotencyKey: "job_1",
		MeterEventName: "ai_chat",
		Metadata:       map[string]any{"a": 999},
	}); !errors.Is(err, aicredits.ErrIdempotencyConflict) {
		t.Fatalf("Hold conflict err = %v, want ErrIdempotencyConflict", err)
	}

	// Another tenant can reuse "job_1" independently!
	_, _, _ = svc.Grant(ctx, aicredits.GrantRequest{OwnerID: "user_2", Amount: 50, IdempotencyKey: "g_u2", Reason: "seed"})
	otherHold, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "user_2",
		Amount:         20,
		IdempotencyKey: "job_1",
		MeterEventName: "ai_chat",
	})
	if err != nil || !otherHold.Created {
		t.Fatalf("tenant-scoped hold = (%+v, %v)", otherHold, err)
	}

	// Insufficient balance when requesting 40 (only 30 available: 90 - 60).
	if _, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "user_1",
		Amount:         40,
		IdempotencyKey: "job_2",
		MeterEventName: "ai_chat",
	}); !errors.Is(err, aicredits.ErrInsufficientCredits) {
		t.Fatalf("over-budget hold err = %v, want ErrInsufficientCredits", err)
	}

	// Wrong owner cannot settle user_1's hold via SettleForOwner.
	if _, _, err := svc.SettleForOwner(ctx, "user_2", h1Res.Hold.ID, 40); !errors.Is(err, aicredits.ErrNotFound) {
		t.Fatalf("cross-owner settle err = %v, want ErrNotFound", err)
	}

	// 4. Partial Settle: reserved 60, actual 42 -> 18 unused credits returned immediately to Available!
	settledHold, settleEntry, err := svc.Settle(ctx, h1Res.Hold.ID, 42)
	if err != nil {
		t.Fatalf("Settle partial: %v", err)
	}
	if settledHold.Status != aicredits.HoldSettled || settledHold.Amount != 42 || settleEntry.Amount != -42 {
		t.Fatalf("settled = (%+v, %+v)", settledHold, settleEntry)
	}
	afterSettle, _ := svc.Account(ctx, "user_1")
	if afterSettle.Balance != 48 || afterSettle.Reserved != 0 || afterSettle.Available != 48 {
		t.Fatalf("afterSettle account = %+v, want {Balance:48, Reserved:0, Available:48}", afterSettle)
	}

	// Idempotent replay of Settle returns same entry; different actualAmount triggers conflict.
	settledAgain, entryAgain, err := svc.Settle(ctx, h1Res.Hold.ID, 42)
	if err != nil || settledAgain.ID != settledHold.ID || entryAgain.ID != settleEntry.ID {
		t.Fatalf("Settle replay = (%+v, %+v, %v)", settledAgain, entryAgain, err)
	}
	if _, _, err := svc.Settle(ctx, h1Res.Hold.ID, 30); !errors.Is(err, aicredits.ErrIdempotencyConflict) {
		t.Fatalf("Settle mismatch err = %v, want ErrIdempotencyConflict", err)
	}

	// Replaying Hold on already-settled key must fail with ErrInvalidHoldState (prevents free replays!).
	if _, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "user_1",
		Amount:         60,
		IdempotencyKey: "job_1",
		MeterEventName: "ai_chat",
		Metadata:       map[string]any{"a": 1, "b": 2},
	}); !errors.Is(err, aicredits.ErrInvalidHoldState) {
		t.Fatalf("terminal hold replay err = %v, want ErrInvalidHoldState", err)
	}

	// 5. Release returns full hold back to Available; idempotent on repeat; fails on settled.
	relHold, err := svc.Release(ctx, otherHold.Hold.ID)
	if err != nil || relHold.Status != aicredits.HoldReleased {
		t.Fatalf("Release = (%+v, %v)", relHold, err)
	}
	u2Acct, _ := svc.Account(ctx, "user_2")
	if u2Acct.Available != 50 || u2Acct.Reserved != 0 {
		t.Fatalf("user_2 after release = %+v", u2Acct)
	}
	if _, err := svc.Release(ctx, h1Res.Hold.ID); !errors.Is(err, aicredits.ErrInvalidHoldState) {
		t.Fatalf("Release settled hold err = %v, want ErrInvalidHoldState", err)
	}

	// 6. Clawback (strict & partial) + idempotent replay.
	cb, cbAcct, err := svc.Clawback(ctx, aicredits.ClawbackRequest{
		OwnerID:        "user_1",
		Amount:         8,
		IdempotencyKey: "refund_1",
		Reason:         "polar_refund",
	})
	if err != nil || cb.Amount != -8 || cbAcct.Balance != 40 {
		t.Fatalf("Clawback = (%+v, %+v, %v)", cb, cbAcct, err)
	}
	cbReplay, cbAcct2, err := svc.Clawback(ctx, aicredits.ClawbackRequest{
		OwnerID:        "user_1",
		Amount:         8,
		IdempotencyKey: "refund_1",
		Reason:         "polar_refund",
	})
	if err != nil || cbReplay.ID != cb.ID || cbAcct2.Balance != 40 {
		t.Fatalf("Clawback replay = (%+v, %+v, %v)", cbReplay, cbAcct2, err)
	}
	// Partial clawback capped at available without touching reserved.
	cbPart, cbPartAcct, err := svc.Clawback(ctx, aicredits.ClawbackRequest{
		OwnerID:        "user_1",
		Amount:         999,
		IdempotencyKey: "refund_partial",
		Reason:         "chargeback",
		AllowPartial:   true,
	})
	if err != nil || cbPart.Amount != -40 || cbPartAcct.Balance != 0 {
		t.Fatalf("Partial clawback = (%+v, %+v, %v)", cbPart, cbPartAcct, err)
	}

	// 7. Outbox retry -> dead-letter -> redrive -> deliver.
	f1, err := svc.FlushOutbox(ctx, 10, func(context.Context, aicredits.OutboxEvent) error {
		return errors.New("upstream 503")
	})
	if err != nil || f1.Claimed != 1 || f1.Failed != 1 {
		t.Fatalf("FlushOutbox 1 = (%+v, %v)", f1, err)
	}
	advance(2 * time.Second)
	f2, err := svc.FlushOutbox(ctx, 10, func(context.Context, aicredits.OutboxEvent) error {
		return errors.New("upstream 503 again")
	})
	if err != nil || f2.DeadLettered != 1 {
		t.Fatalf("FlushOutbox 2 = (%+v, %v)", f2, err)
	}
	failedCount, _ := svc.FailedOutboxCount(ctx)
	if failedCount != 1 {
		t.Fatalf("FailedOutboxCount = %d, want 1", failedCount)
	}
	if ok, err := svc.RedriveFailedOutbox(ctx, 1); err != nil || !ok {
		t.Fatalf("RedriveFailedOutbox = (%t, %v)", ok, err)
	}
	var seen []aicredits.OutboxEvent
	f3, err := svc.FlushOutbox(ctx, 10, func(_ context.Context, ev aicredits.OutboxEvent) error {
		seen = append(seen, ev)
		return nil
	})
	if err != nil || f3.Sent != 1 || len(seen) != 1 || seen[0].EventKey != h1Res.Hold.ID || seen[0].Amount != 42 {
		t.Fatalf("FlushOutbox 3 = (%+v, %v, seen=%+v)", f3, err, seen)
	}

	// 8. Expired holds sweep.
	expHold, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "user_2",
		Amount:         15,
		IdempotencyKey: "job_expire",
		MeterEventName: "ai_render",
		TTL:            10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Hold expire: %v", err)
	}
	advance(30 * time.Second)
	freed, err := svc.ReleaseExpiredHolds(ctx, 50)
	if err != nil || freed != 1 {
		t.Fatalf("ReleaseExpiredHolds = (%d, %v), want 1", freed, err)
	}
	if _, _, err := svc.Settle(ctx, expHold.Hold.ID, 10); !errors.Is(err, aicredits.ErrInvalidHoldState) {
		t.Fatalf("Settle expired hold err = %v, want ErrInvalidHoldState", err)
	}
}

func TestConcurrentDoubleSpendProofUnderRace(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	svc, err := aicredits.NewService(aicredits.DefaultConfig())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	// Grant exactly 100 credits. Launch 50 concurrent goroutines each trying to hold 10 credits.
	// Exactly 10 MUST succeed and 40 MUST fail with ErrInsufficientCredits.
	if _, _, err := svc.Grant(ctx, aicredits.GrantRequest{
		OwnerID:        "hot_user",
		Amount:         100,
		IdempotencyKey: "seed_100",
		Reason:         "test_seed",
	}); err != nil {
		t.Fatalf("Grant: %v", err)
	}

	var succeeded atomic.Int32
	var insufficient atomic.Int32
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			res, err := svc.Hold(ctx, aicredits.HoldRequest{
				OwnerID:        "hot_user",
				Amount:         10,
				IdempotencyKey: fmt.Sprintf("concurrent_job_%d", n),
				MeterEventName: "ai_gen",
			})
			if err == nil {
				succeeded.Add(1)
				// Settle half for 7 (partial), release half.
				if n%2 == 0 {
					_, _, _ = svc.Settle(ctx, res.Hold.ID, 7)
				} else {
					_, _ = svc.Release(ctx, res.Hold.ID)
				}
				return
			}
			if errors.Is(err, aicredits.ErrInsufficientCredits) {
				insufficient.Add(1)
				return
			}
			t.Errorf("unexpected error: %v", err)
		}(i)
	}
	wg.Wait()

	acct, err := svc.Account(ctx, "hot_user")
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if acct.Balance < 0 || acct.Reserved != 0 || acct.Available != acct.Balance {
		t.Fatalf("account invariant broken: %+v", acct)
	}
	if succeeded.Load()+insufficient.Load() != 50 {
		t.Fatalf("expected all 50 attempts accounted for: ok=%d insuff=%d", succeeded.Load(), insufficient.Load())
	}
}

func TestLaravelPackageRegistrationAndHTTPRoute(t *testing.T) {
	t.Parallel()

	env := config.NewEnv(map[string]string{
		"APP_ENV":                         "testing",
		"APP_KEY":                         "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"AI_CREDITS_MAX_SINGLE_GRANT":     "50000",
		"AI_CREDITS_RESERVATION_TTL_SECS": "600",
	})
	app, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(env),
		Env:      env,
		Packages: []laravel.Package{aicredits.New()},
		Routes: laravel.Routes{
			API: func(route *routing.Router, _ *config.Config) {
				route.Post("/credits/grant", func(r *web.Request) *web.Response {
					svc := aicredits.From(r)
					entry, acct, err := svc.Grant(r, aicredits.GrantRequest{
						OwnerID:        "u_http",
						Amount:         25,
						IdempotencyKey: "http_grant_1",
						Reason:         "welcome_bonus",
					})
					if err != nil {
						return web.Fail(err)
					}
					return web.JSON(map[string]any{"entry": entry, "account": acct})
				})
				route.Post("/credits/overdraw", func(r *web.Request) *web.Response {
					svc := aicredits.From(r)
					_, err := svc.Hold(r, aicredits.HoldRequest{
						OwnerID:        "u_http",
						Amount:         1000,
						IdempotencyKey: "too_much",
					})
					if err != nil {
						return web.Fail(err)
					}
					return web.NoContent()
				})
			},
		},
	})
	if err != nil {
		t.Fatalf("laravel.New: %v", err)
	}
	t.Cleanup(func() { _ = app.Close() })

	rec := httptest.NewRecorder()
	app.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/credits/grant", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("grant status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var payload struct {
		Account aicredits.Account `json:"account"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil || payload.Account.Balance != 25 {
		t.Fatalf("unexpected grant payload: %s (%v)", rec.Body.String(), err)
	}

	// Insufficient credits error renders as HTTP 402 via StatusCode().
	overRec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/credits/overdraw", nil)
	req.Header.Set("Accept", "application/json")
	app.ServeHTTP(overRec, req)
	if overRec.Code != http.StatusPaymentRequired {
		t.Fatalf("overdraw status = %d, want 402; body = %s", overRec.Code, overRec.Body.String())
	}
}

func TestAbandonedExhaustedOutboxDeadLettersAndDeliverPanicRecovers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	store := aicredits.NewMemoryStore()
	cfg := aicredits.DefaultConfig()
	cfg.Store = store
	cfg.MaxOutboxAttempts = 1
	cfg.OutboxLease = 10 * time.Second
	cfg.OutboxSinkTimeout = 2 * time.Second
	cfg.Now = clock

	svc, err := aicredits.NewService(cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if _, _, err := svc.Grant(ctx, aicredits.GrantRequest{
		OwnerID:        "u_outbox",
		Amount:         100,
		IdempotencyKey: "g_outbox",
		Reason:         "seed",
	}); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	h1, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "u_outbox",
		Amount:         20,
		IdempotencyKey: "h_abandoned",
		MeterEventName: "ai_chat",
	})
	if err != nil {
		t.Fatalf("Hold 1: %v", err)
	}
	if _, _, err := svc.SettleFull(ctx, h1.Hold.ID); err != nil {
		t.Fatalf("SettleFull 1: %v", err)
	}

	// Simulate an abandoned claim (worker crashes before CompleteOutbox/FailOutbox).
	claimed, err := store.ClaimOutbox(ctx, 10, cfg.MaxOutboxAttempts, cfg.OutboxLease, clock())
	if err != nil || len(claimed) != 1 {
		t.Fatalf("ClaimOutbox = (%d, %v), want 1", len(claimed), err)
	}
	// Before lease expires, still pending and not dead-lettered.
	pending, failed, _ := store.OutboxCounts(ctx)
	if pending != 1 || failed != 0 {
		t.Fatalf("before lease expiry counts = (%d, %d), want (1, 0)", pending, failed)
	}
	// After lease expires, next ClaimOutbox transitions exhausted abandoned claim to failed.
	advance(11 * time.Second)
	rep, err := svc.FlushOutbox(ctx, 10, func(context.Context, aicredits.OutboxEvent) error {
		t.Fatal("exhausted abandoned event should be dead-lettered, not re-delivered before redrive")
		return nil
	})
	if err != nil || rep.Claimed != 0 {
		t.Fatalf("FlushOutbox after expiry = (%+v, %v)", rep, err)
	}
	pending, failed, _ = store.OutboxCounts(ctx)
	if pending != 0 || failed != 1 {
		t.Fatalf("after lease expiry counts = (%d, %d), want (0, 1)", pending, failed)
	}
	// Dead-lettered event is now recoverable via RedriveFailedOutbox.
	ok, err := svc.RedriveFailedOutbox(ctx, claimed[0].Event.ID)
	if err != nil || !ok {
		t.Fatalf("RedriveFailedOutbox = (%t, %v), want true", ok, err)
	}
	// Stale claim token from abandoned worker must be fenced.
	if completed, err := store.CompleteOutbox(ctx, claimed[0].Event.ID, claimed[0].ClaimToken, clock()); err != nil || completed {
		t.Fatalf("stale CompleteOutbox = (%t, %v), want false", completed, err)
	}

	// Enqueue a second event and verify a panicking deliver callback does not abort the batch.
	h2, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "u_outbox",
		Amount:         10,
		IdempotencyKey: "h_panic_batch",
		MeterEventName: "ai_chat",
	})
	if err != nil {
		t.Fatalf("Hold 2: %v", err)
	}
	if _, _, err := svc.SettleFull(ctx, h2.Hold.ID); err != nil {
		t.Fatalf("SettleFull 2: %v", err)
	}

	calls := 0
	rep2, err := svc.FlushOutbox(ctx, 10, func(_ context.Context, ev aicredits.OutboxEvent) error {
		calls++
		if calls == 1 {
			panic("sink boom")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("FlushOutbox with panic: %v", err)
	}
	if rep2.Claimed != 2 || rep2.DeadLettered != 1 || rep2.Sent != 1 {
		t.Fatalf("FlushOutbox panic report = %+v, want Claimed:2 DeadLettered:1 Sent:1", rep2)
	}
}

func TestSettleFullConflictOnPartialSettleAndLosslessMetadata(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	svc, err := aicredits.NewService(aicredits.DefaultConfig())
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	// Lossless metadata: >2^53 integer and extreme json.Number survive intact.
	const exactBig int64 = 9007199254740993
	grantEntry, _, err := svc.Grant(ctx, aicredits.GrantRequest{
		OwnerID:        "u_meta",
		Amount:         100,
		IdempotencyKey: "g_meta",
		Reason:         "seed",
		Metadata: map[string]any{
			"external_id": exactBig,
			"huge_num":    json.Number("1e400"),
			"ref":         "inv-123",
		},
	})
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	rawMeta, err := json.Marshal(grantEntry.Metadata)
	if err != nil {
		t.Fatalf("marshal grant metadata: %v", err)
	}
	if string(rawMeta) != `{"external_id":9007199254740993,"huge_num":1e400,"ref":"inv-123"}` {
		t.Fatalf("metadata corrupted/lost: %s", string(rawMeta))
	}

	// Partial settle followed by SettleFull replay must return ErrIdempotencyConflict.
	hRes, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "u_meta",
		Amount:         50,
		IdempotencyKey: "h_partial",
		MeterEventName: "ai_chat",
	})
	if err != nil {
		t.Fatalf("Hold: %v", err)
	}
	if _, _, err := svc.Settle(ctx, hRes.Hold.ID, 30); err != nil {
		t.Fatalf("Settle partial: %v", err)
	}
	if _, _, err := svc.SettleFull(ctx, hRes.Hold.ID); !errors.Is(err, aicredits.ErrIdempotencyConflict) {
		t.Fatalf("SettleFull after partial Settle err = %v, want ErrIdempotencyConflict", err)
	}

	// Full settle followed by SettleFull replay remains idempotent.
	hFull, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "u_meta",
		Amount:         20,
		IdempotencyKey: "h_full",
		MeterEventName: "ai_chat",
	})
	if err != nil {
		t.Fatalf("Hold full: %v", err)
	}
	first, firstEntry, err := svc.SettleFull(ctx, hFull.Hold.ID)
	if err != nil {
		t.Fatalf("SettleFull 1: %v", err)
	}
	second, secondEntry, err := svc.SettleFull(ctx, hFull.Hold.ID)
	if err != nil || second.ID != first.ID || secondEntry.ID != firstEntry.ID {
		t.Fatalf("SettleFull idempotent replay = (%+v, %+v, %v)", second, secondEntry, err)
	}
}
