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
	var holdsMu sync.Mutex
	var holds []aicredits.Hold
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
				holdsMu.Lock()
				holds = append(holds, res.Hold)
				holdsMu.Unlock()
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

	if succeeded.Load() != 10 || insufficient.Load() != 40 {
		t.Fatalf("expected exactly 10 holds and 40 ErrInsufficientCredits, got ok=%d insuff=%d", succeeded.Load(), insufficient.Load())
	}
	midAcct, err := svc.Account(ctx, "hot_user")
	if err != nil {
		t.Fatalf("mid Account: %v", err)
	}
	if midAcct.Balance != 100 || midAcct.Reserved != 100 || midAcct.Available != 0 {
		t.Fatalf("mid account invariant broken: %+v", midAcct)
	}

	// Phase 2: settle 5 holds for 7 credits each (35 charged), release 5 holds (0 charged).
	for idx, h := range holds {
		if idx%2 == 0 {
			if _, _, err := svc.Settle(ctx, h.ID, 7); err != nil {
				t.Fatalf("Settle(%s): %v", h.ID, err)
			}
		} else {
			if _, err := svc.Release(ctx, h.ID); err != nil {
				t.Fatalf("Release(%s): %v", h.ID, err)
			}
		}
	}

	acct, err := svc.Account(ctx, "hot_user")
	if err != nil {
		t.Fatalf("Account: %v", err)
	}
	if acct.Balance != 65 || acct.Reserved != 0 || acct.Available != 65 {
		t.Fatalf("final account = %+v, want Balance=65 Reserved=0 Available=65", acct)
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
	fixedNow := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	app, err := laravel.New(laravel.Options{
		Config: config.FromEnv(env),
		Env:    env,
		Packages: []laravel.Package{aicredits.New(func(c *aicredits.Config) {
			c.Now = func() time.Time { return fixedNow }
		})},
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
				route.Post("/credits/grant-too-big", func(r *web.Request) *web.Response {
					svc := aicredits.From(r)
					_, _, err := svc.Grant(r, aicredits.GrantRequest{
						OwnerID:        "u_http",
						Amount:         50001,
						IdempotencyKey: "http_grant_big",
						Reason:         "too_large",
					})
					if err != nil {
						return web.Fail(err)
					}
					return web.NoContent()
				})
				route.Post("/credits/hold", func(r *web.Request) *web.Response {
					svc := aicredits.From(r)
					res, err := svc.Hold(r, aicredits.HoldRequest{
						OwnerID:        "u_http",
						Amount:         10,
						IdempotencyKey: "http_hold_1",
					})
					if err != nil {
						return web.Fail(err)
					}
					return web.JSON(res.Hold)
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

	// Configured AI_CREDITS_MAX_SINGLE_GRANT=50000 rejects 50001 with HTTP 422.
	bigRec := httptest.NewRecorder()
	bigReq := httptest.NewRequest(http.MethodPost, "/api/credits/grant-too-big", nil)
	bigReq.Header.Set("Accept", "application/json")
	app.ServeHTTP(bigRec, bigReq)
	if bigRec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("grant-too-big status = %d, want 422; body = %s", bigRec.Code, bigRec.Body.String())
	}

	// Configured AI_CREDITS_RESERVATION_TTL_SECS=600 is applied to default holds.
	holdRec := httptest.NewRecorder()
	app.ServeHTTP(holdRec, httptest.NewRequest(http.MethodPost, "/api/credits/hold", nil))
	if holdRec.Code != http.StatusOK {
		t.Fatalf("hold status = %d, body = %s", holdRec.Code, holdRec.Body.String())
	}
	var gotHold aicredits.Hold
	if err := json.Unmarshal(holdRec.Body.Bytes(), &gotHold); err != nil {
		t.Fatalf("unmarshal hold: %v", err)
	}
	if gotHold.ExpiresAt.Sub(gotHold.CreatedAt) != 600*time.Second {
		t.Fatalf("hold TTL = %s, want 600s", gotHold.ExpiresAt.Sub(gotHold.CreatedAt))
	}

	// Insufficient credits error renders as HTTP 402 via StatusCode().
	overRec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/credits/overdraw", nil)
	req.Header.Set("Accept", "application/json")
	app.ServeHTTP(overRec, req)
	if overRec.Code != http.StatusPaymentRequired {
		t.Fatalf("overdraw status = %d, want 402; body = %s", overRec.Code, overRec.Body.String())
	}

	// Out-of-range environment configuration fails startup.
	badEnv := config.NewEnv(map[string]string{
		"APP_ENV":                         "testing",
		"APP_KEY":                         "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
		"AI_CREDITS_RESERVATION_TTL_SECS": "1",
	})
	if _, err := laravel.New(laravel.Options{
		Config:   config.FromEnv(badEnv),
		Env:      badEnv,
		Packages: []laravel.Package{aicredits.New()},
	}); !errors.Is(err, aicredits.ErrInvalidConfig) {
		t.Fatalf("invalid env err = %v, want ErrInvalidConfig", err)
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
	if err != nil || rep.Claimed != 0 || rep.DeadLettered != 1 {
		t.Fatalf("FlushOutbox after expiry = (%+v, %v), want Claimed:0 DeadLettered:1", rep, err)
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

type statefulMarshaler struct {
	calls atomic.Int32
}

func (s *statefulMarshaler) MarshalJSON() ([]byte, error) {
	n := s.calls.Add(1)
	return []byte(fmt.Sprintf("%d", n)), nil
}

type failFirstCompleteStore struct {
	*aicredits.MemoryStore
	failedOnce atomic.Bool
}

func (f *failFirstCompleteStore) CompleteOutbox(ctx context.Context, id int64, claimToken string, now time.Time) (bool, error) {
	if f.failedOnce.CompareAndSwap(false, true) {
		return false, errors.New("transient db write error")
	}
	return f.MemoryStore.CompleteOutbox(ctx, id, claimToken, now)
}

func TestOutboxJustInTimeClaimNilDeliverCancelAndBackoff(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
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

	mem := aicredits.NewMemoryStore()
	wrap := &failFirstCompleteStore{MemoryStore: mem}
	cfg := aicredits.DefaultConfig()
	cfg.Store = wrap
	cfg.MaxOutboxAttempts = 1
	cfg.OutboxLease = 60 * time.Second
	cfg.OutboxSinkTimeout = 30 * time.Second
	cfg.Now = clock

	svc, err := aicredits.NewService(cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if _, _, err := svc.Grant(ctx, aicredits.GrantRequest{
		OwnerID: "u_jit", Amount: 100, IdempotencyKey: "g_jit", Reason: "seed",
	}); err != nil {
		t.Fatalf("Grant: %v", err)
	}
	for i := range 3 {
		h, err := svc.Hold(ctx, aicredits.HoldRequest{
			OwnerID: "u_jit", Amount: 10, IdempotencyKey: fmt.Sprintf("h_jit_%d", i),
		})
		if err != nil {
			t.Fatalf("Hold %d: %v", i, err)
		}
		if _, _, err := svc.SettleFull(ctx, h.Hold.ID); err != nil {
			t.Fatalf("SettleFull %d: %v", i, err)
		}
	}

	// 1. Nil deliver callback returns ErrInvalidInput without claiming or dead-lettering events.
	if _, err := svc.FlushOutbox(ctx, 10, nil); !errors.Is(err, aicredits.ErrInvalidInput) {
		t.Fatalf("nil deliver err = %v, want ErrInvalidInput", err)
	}
	pending, failed, _ := mem.OutboxCounts(ctx)
	if pending != 3 || failed != 0 {
		t.Fatalf("after nil deliver counts = (%d, %d), want (3, 0)", pending, failed)
	}

	// 2. Pre-canceled context does not claim or consume retries.
	preCanceled, cancelPre := context.WithCancel(ctx)
	cancelPre()
	if _, err := svc.FlushOutbox(preCanceled, 10, func(context.Context, aicredits.OutboxEvent) error {
		t.Fatal("deliver must not run for pre-canceled context")
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled err = %v, want context.Canceled", err)
	}
	pending, failed, _ = mem.OutboxCounts(ctx)
	if pending != 3 || failed != 0 {
		t.Fatalf("after pre-cancel counts = (%d, %d), want (3, 0)", pending, failed)
	}

	// 3. CompleteOutbox failure on event 1 does NOT claim or burn attempts on events 2 and 3.
	if _, err := svc.FlushOutbox(ctx, 10, func(context.Context, aicredits.OutboxEvent) error {
		return nil
	}); err == nil {
		t.Fatal("expected error from failing CompleteOutbox")
	}

	// 4. Slow sequential deliveries (25s each on 60s lease) never expire later events' leases,
	// and mid-batch context cancellation leaves event 3 unclaimed.
	midCtx, cancelMid := context.WithCancel(ctx)
	delivered := 0
	rep, err := svc.FlushOutbox(midCtx, 10, func(context.Context, aicredits.OutboxEvent) error {
		delivered++
		advance(25 * time.Second)
		cancelMid()
		return nil
	})
	if !errors.Is(err, context.Canceled) || rep.Sent != 1 || delivered != 1 {
		t.Fatalf("mid-cancel flush = (%+v, %v, delivered=%d)", rep, err, delivered)
	}
	// Event 3 is still pending and deliverable with 0 prior attempts!
	rep3, err := svc.FlushOutbox(ctx, 10, func(context.Context, aicredits.OutboxEvent) error {
		advance(25 * time.Second)
		return nil
	})
	if err != nil || rep3.Sent != 1 || rep3.LostLease != 0 {
		t.Fatalf("final flush = (%+v, %v), want Sent:1 LostLease:0", rep3, err)
	}

	// 5. Exponential backoff with small base (10ms) keeps growing past attempt 13 and saturates at 1h.
	bStore := aicredits.NewMemoryStore()
	bCfg := aicredits.DefaultConfig()
	bCfg.Store = bStore
	bCfg.MaxOutboxAttempts = 30
	bCfg.OutboxBackoffBase = 10 * time.Millisecond
	bCfg.OutboxLease = 5 * time.Second
	bCfg.OutboxSinkTimeout = time.Second
	bNow := time.Date(2026, 12, 8, 13, 0, 0, 0, time.UTC)
	bCfg.Now = func() time.Time { return bNow }

	bSvc, err := aicredits.NewService(bCfg)
	if err != nil {
		t.Fatalf("bSvc: %v", err)
	}
	_, _, _ = bSvc.Grant(ctx, aicredits.GrantRequest{OwnerID: "u_bo", Amount: 10, IdempotencyKey: "g_bo", Reason: "seed"})
	bh, _ := bSvc.Hold(ctx, aicredits.HoldRequest{OwnerID: "u_bo", Amount: 5, IdempotencyKey: "h_bo"})
	_, _, _ = bSvc.SettleFull(ctx, bh.Hold.ID)

	var lastDelay time.Duration
	for attempt := 1; attempt <= 20; attempt++ {
		claimed, err := bStore.ClaimOutbox(ctx, 1, bCfg.MaxOutboxAttempts, bCfg.OutboxLease, bNow)
		if err != nil || len(claimed) != 1 {
			t.Fatalf("attempt %d claim = (%d, %v)", attempt, len(claimed), err)
		}
		dead, ok, err := bStore.FailOutbox(ctx, claimed[0].Event.ID, claimed[0].ClaimToken, "err", bCfg.MaxOutboxAttempts, bCfg.OutboxBackoffBase, bNow)
		if err != nil || !ok || dead {
			t.Fatalf("attempt %d fail = (%t, %t, %v)", attempt, dead, ok, err)
		}
		// Advance past expected delay: 10ms * 2^(attempt-1), capped at 1h.
		expected := bCfg.OutboxBackoffBase
		for i := 1; i < attempt; i++ {
			if expected >= time.Hour/2 {
				expected = time.Hour
				break
			}
			expected *= 2
		}
		// Must not be claimable 1ms before expected delay.
		tooEarly, _ := bStore.ClaimOutbox(ctx, 1, bCfg.MaxOutboxAttempts, bCfg.OutboxLease, bNow.Add(expected-time.Millisecond))
		if len(tooEarly) != 0 {
			t.Fatalf("attempt %d claimed early before %s", attempt, expected)
		}
		bNow = bNow.Add(expected)
		lastDelay = expected
	}
	if lastDelay != time.Hour {
		t.Fatalf("expected backoff to saturate at 1h, got %s", lastDelay)
	}
}

func TestHoldExpirationEnforcedLazilyTTLReplayAndSinglePassMetadata(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	cfg := aicredits.DefaultConfig()
	cfg.Now = clock
	svc, err := aicredits.NewService(cfg)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	// Single-pass metadata marshaling.
	sm := &statefulMarshaler{}
	entry, _, err := svc.Grant(ctx, aicredits.GrantRequest{
		OwnerID:        "u_exp",
		Amount:         100,
		IdempotencyKey: "g_exp",
		Reason:         "seed",
		Metadata:       map[string]any{"seq": sm},
	})
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if sm.calls.Load() != 1 {
		t.Fatalf("expected metadata marshaler invoked once, got %d", sm.calls.Load())
	}
	if fmt.Sprint(entry.Metadata["seq"]) != "1" {
		t.Fatalf("persisted metadata seq = %v, want 1", entry.Metadata["seq"])
	}

	// Hold TTL conflict check and replay after ExtendHold.
	h1, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "u_exp",
		Amount:         30,
		IdempotencyKey: "h_ttl",
		TTL:            60 * time.Second,
	})
	if err != nil || !h1.Created {
		t.Fatalf("Hold 1: (%+v, %v)", h1, err)
	}
	if _, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "u_exp",
		Amount:         30,
		IdempotencyKey: "h_ttl",
		TTL:            120 * time.Second,
	}); !errors.Is(err, aicredits.ErrIdempotencyConflict) {
		t.Fatalf("conflicting TTL err = %v, want ErrIdempotencyConflict", err)
	}
	if _, err := svc.ExtendHold(ctx, "u_exp", h1.Hold.ID, 120*time.Second); err != nil {
		t.Fatalf("ExtendHold: %v", err)
	}
	// Replay with original TTL succeeds even after ExtendHold updated ExpiresAt.
	replay, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "u_exp",
		Amount:         30,
		IdempotencyKey: "h_ttl",
		TTL:            60 * time.Second,
	})
	if err != nil || replay.Created || replay.Hold.ID != h1.Hold.ID {
		t.Fatalf("Hold replay after extend: (%+v, %v)", replay, err)
	}

	// Advance clock to exact expiration boundary without running ReleaseExpiredHolds.
	now = replay.Hold.ExpiresAt
	if _, _, err := svc.SettleFull(ctx, h1.Hold.ID); !errors.Is(err, aicredits.ErrInvalidHoldState) {
		t.Fatalf("Settle at expiry boundary err = %v, want ErrInvalidHoldState", err)
	}
	acct, _ := svc.Account(ctx, "u_exp")
	if acct.Reserved != 0 || acct.Available != 100 {
		t.Fatalf("credits not released on lazy expiry: %+v", acct)
	}
	// Subsequent sweeper finds 0 expired holds and does not double-release.
	if freed, err := svc.ReleaseExpiredHolds(ctx, 10); err != nil || freed != 0 {
		t.Fatalf("ReleaseExpiredHolds after lazy expiry = (%d, %v), want (0, nil)", freed, err)
	}

	// Verify ExtendHold and Hold replay also enforce expiration lazily.
	h2, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "u_exp",
		Amount:         20,
		IdempotencyKey: "h_exp_extend",
		TTL:            30 * time.Second,
	})
	if err != nil {
		t.Fatalf("Hold 2: %v", err)
	}
	now = now.Add(31 * time.Second)
	if _, err := svc.ExtendHold(ctx, "u_exp", h2.Hold.ID, 30*time.Second); !errors.Is(err, aicredits.ErrInvalidHoldState) {
		t.Fatalf("ExtendHold after expiry err = %v, want ErrInvalidHoldState", err)
	}
	if _, err := svc.Hold(ctx, aicredits.HoldRequest{
		OwnerID:        "u_exp",
		Amount:         20,
		IdempotencyKey: "h_exp_extend",
		TTL:            30 * time.Second,
	}); !errors.Is(err, aicredits.ErrInvalidHoldState) {
		t.Fatalf("Hold replay after expiry err = %v, want ErrInvalidHoldState", err)
	}
	acct, _ = svc.Account(ctx, "u_exp")
	if acct.Reserved != 0 || acct.Available != 100 {
		t.Fatalf("account after h2 expiry = %+v, want Reserved=0 Available=100", acct)
	}
}
