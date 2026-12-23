package grpcserver_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	grpcserver "github.com/archite-os/archite/server/internal/adapters/grpc"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/obs"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpc_health_v1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

func TestAcceptance_UDSPeerCredAndSoloIdentityRejection(t *testing.T) {
	t.Run("public_endpoints_and_uds_peercred", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		healthResp, err := env.health.Check(ctx, &grpc_health_v1.HealthCheckRequest{}, grpc.WaitForReady(true))
		if err != nil || healthResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			t.Fatalf("health check = (%v, %v), want SERVING", healthResp, err)
		}
		if _, err := env.client.GetServerCapabilities(ctx, &architev1.GetServerCapabilitiesRequest{}); err != nil {
			t.Fatalf("GetServerCapabilities: %v", err)
		}

		// Real UDS SO_PEERCRED injects SoloLocalTenantUUID + OS UID-derived OperatorID.
		const idemKey = "uds-peercred-1"
		if _, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: idemKey,
			ScopeId:        "repo/uds",
			Objective:      "verify SO_PEERCRED principal",
		}); err != nil {
			t.Fatalf("StartRun over UDS: %v", err)
		}

		expectedOpID := currentTestOperatorID(t)
		rec, err := env.store.GetIdempotencyKey(ctx, ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     expectedOpID,
			RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
			IdempotencyKey: idemKey,
		})
		if err != nil {
			t.Fatalf("GetIdempotencyKey for SO_PEERCRED operator %s: %v", expectedOpID, err)
		}
		if rec.Status != ports.IdempotencyStatusCompleted {
			t.Fatalf("idempotency status = %q, want COMPLETED", rec.Status)
		}
	})

	t.Run("bufconn_fallback_identity", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		bufLis := bufconn.Listen(1 << 20)
		t.Cleanup(func() { _ = bufLis.Close() })
		bufCtx, bufCancel := context.WithCancel(t.Context())
		bufServeErr := make(chan error, 1)
		bufSrv := grpcserver.New(grpcserver.Config{
			Version:           "bufconn-test",
			ShutdownTimeout:   2 * time.Second,
			ControlPlaneStore: env.store,
			IdempotencyStore:  env.store,
			RunControlStore:   env.store,
			SnapshotStore:     env.store,
		}, obs.New(obs.Config{Level: slog.LevelError, Writer: io.Discard}))
		go func() {
			bufServeErr <- bufSrv.Serve(bufCtx, bufLis)
		}()
		t.Cleanup(func() {
			bufCancel()
			select {
			case err := <-bufServeErr:
				if err != nil {
					t.Errorf("bufSrv.Serve: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Errorf("timed out waiting for bufSrv.Serve exit")
			}
		})

		bufConn, err := grpc.NewClient(
			"passthrough:///bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return bufLis.DialContext(ctx)
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			t.Fatalf("bufconn grpc.NewClient: %v", err)
		}
		t.Cleanup(func() { _ = bufConn.Close() })
		bufClient := architev1.NewArchiteuthisServiceClient(bufConn)

		// bufconn has no SO_PEERCRED; the interceptor must fall back to a
		// synthetic local identity (SoloLocalTenantUUID + OS UID-derived
		// operator). Prove it by checking the persisted idempotency row.
		const bufIdemKey = "bufconn-fallback-identity"
		if _, err := bufClient.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: bufIdemKey,
			ScopeId:        "repo/bufconn",
			Objective:      "verify fallback identity",
		}); err != nil {
			t.Fatalf("StartRun over bufconn: %v", err)
		}

		expectedOp := currentTestOperatorID(t)
		rec, err := env.store.GetIdempotencyKey(ctx, ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     expectedOp,
			RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
			IdempotencyKey: bufIdemKey,
		})
		if err != nil {
			t.Fatalf("GetIdempotencyKey for bufconn fallback operator %s: %v", expectedOp, err)
		}
		if rec.Status != ports.IdempotencyStatusCompleted {
			t.Fatalf("bufconn idempotency status = %q, want COMPLETED", rec.Status)
		}
	})

	t.Run("metadata_tenant_and_operator_claims", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		foreignTenant := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "tenant:foreign-rejected").String()
		tenantCases := []struct {
			name       string
			val        string
			wantCode   codes.Code
			wantReason architeerr.Reason
		}{
			{name: "platform_uuid", val: identity.PlatformTenantUUID.String(), wantCode: codes.PermissionDenied, wantReason: architeerr.ReasonPlatformTenantForbidden},
			{name: "platform_slug", val: "platform", wantCode: codes.PermissionDenied, wantReason: architeerr.ReasonPlatformTenantForbidden},
			{name: "nil_uuid", val: "00000000-0000-0000-0000-000000000000", wantCode: codes.InvalidArgument},
			{name: "local_slug", val: "local", wantCode: codes.InvalidArgument},
			{name: "solo_local_slug", val: "solo-local", wantCode: codes.InvalidArgument},
			{name: "foreign_tenant_uuid", val: foreignTenant, wantCode: codes.PermissionDenied},
		}

		for _, tc := range tenantCases {
			t.Run("reject_tenant_"+tc.name, func(t *testing.T) {
				mdCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(grpcserver.MetadataTenantID, tc.val))
				_, err := env.client.ListRuns(mdCtx, &architev1.ListRunsRequest{})
				if status.Code(err) != tc.wantCode {
					t.Fatalf("ListRuns(tenant=%q) code = %s, want %s (err=%v)", tc.val, status.Code(err), tc.wantCode, err)
				}
				if tc.wantReason != "" && !architeerr.HasReason(err, tc.wantReason) {
					t.Fatalf("ListRuns(tenant=%q) missing reason %s: %v", tc.val, tc.wantReason, err)
				}
			})
		}

		for _, badOp := range []string{"00000000-0000-0000-0000-000000000000", "local", "operator-slug"} {
			t.Run("reject_operator_"+badOp, func(t *testing.T) {
				mdCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(grpcserver.MetadataOperatorID, badOp))
				_, err := env.client.ListRuns(mdCtx, &architev1.ListRunsRequest{})
				if status.Code(err) != codes.InvalidArgument {
					t.Fatalf("ListRuns(op=%q) code = %s, want InvalidArgument (err=%v)", badOp, status.Code(err), err)
				}
			})
		}

		validOp := identity.NewUUIDv5(identity.ArchiteNamespaceUUID, "operator:custom").String()
		opCtx := metadata.NewOutgoingContext(ctx, metadata.Pairs(grpcserver.MetadataOperatorID, validOp))
		const validOpIdemKey = "valid-op-override-identity"
		if _, err := env.client.StartRun(opCtx, &architev1.StartRunRequest{
			IdempotencyKey: validOpIdemKey,
			ScopeId:        "repo/valid-op",
			Objective:      "verify operator override applied",
		}); err != nil {
			t.Fatalf("StartRun with valid operator override: %v", err)
		}

		parsedOp, err := identity.ParseOperatorID(validOp)
		if err != nil {
			t.Fatalf("ParseOperatorID(validOp): %v", err)
		}
		rec, err := env.store.GetIdempotencyKey(ctx, ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     parsedOp,
			RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
			IdempotencyKey: validOpIdemKey,
		})
		if err != nil {
			t.Fatalf("GetIdempotencyKey for valid operator override %s: %v", parsedOp, err)
		}
		if rec.Status != ports.IdempotencyStatusCompleted {
			t.Fatalf("valid-operator idempotency status = %q, want COMPLETED", rec.Status)
		}
	})
}

func TestAcceptance_IdempotencyEndToEndOverGRPC(t *testing.T) {
	t.Run("replay_and_conflict", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		req := &architev1.StartRunRequest{
			IdempotencyKey: "idem-e2e-replay",
			ScopeId:        "repo/idem",
			Objective:      "build once",
		}
		resp1, err := env.client.StartRun(ctx, req)
		if err != nil {
			t.Fatalf("StartRun #1: %v", err)
		}
		resp2, err := env.client.StartRun(ctx, req)
		if err != nil {
			t.Fatalf("StartRun #2 (replay): %v", err)
		}
		if !proto.Equal(resp1, resp2) {
			t.Fatalf("replay mismatch: got %+v, want %+v", resp2, resp1)
		}
		listed, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{ScopeId: "repo/idem"})
		if err != nil {
			t.Fatalf("ListRuns: %v", err)
		}
		if len(listed.GetRuns()) != 1 {
			t.Fatalf("expected 1 run after idempotent replay, got %d", len(listed.GetRuns()))
		}

		_, err = env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "idem-e2e-replay",
			ScopeId:        "repo/idem",
			Objective:      "build twice with different objective",
		})
		if status.Code(err) != codes.FailedPrecondition || !architeerr.HasReason(err, architeerr.ReasonIdempotencyConflict) {
			t.Fatalf("conflict call = (%s, %v), want FailedPrecondition + %s", status.Code(err), err, architeerr.ReasonIdempotencyConflict)
		}
	})

	t.Run("concurrent_in_flight_returns_in_progress", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		const inflightKey = "idem-e2e-inflight"
		entered, release := env.idemWrap.arm(inflightKey)
		defer release()

		inflightReq := &architev1.StartRunRequest{
			IdempotencyKey: inflightKey,
			ScopeId:        "repo/inflight",
			Objective:      "single flight",
		}
		firstDone := make(chan error, 1)
		var firstResp *architev1.StartRunResponse
		go func() {
			var callErr error
			firstResp, callErr = env.client.StartRun(ctx, inflightReq)
			firstDone <- callErr
		}()

		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for in-flight call to enter ExecuteIdempotent")
		}

		_, dupErr := env.client.StartRun(ctx, inflightReq)
		if status.Code(dupErr) != codes.Aborted {
			t.Fatalf("concurrent dup code = %s, want Aborted (err=%v)", status.Code(dupErr), dupErr)
		}
		info, extractErr := architeerr.FromError(dupErr)
		if extractErr != nil {
			t.Fatalf("FromError(concurrent dup): %v", extractErr)
		}
		if info.Reason != architeerr.ReasonIdempotencyInProgress {
			t.Fatalf("concurrent dup reason = %s, want %s", info.Reason, architeerr.ReasonIdempotencyInProgress)
		}
		if info.Metadata[architeerr.MetadataRetryAfterMS] != "500" {
			t.Fatalf("retry_after_ms = %q, want \"500\"", info.Metadata[architeerr.MetadataRetryAfterMS])
		}

		release()
		if err := <-firstDone; err != nil {
			t.Fatalf("first in-flight call failed: %v", err)
		}
		replayAfterInflight, err := env.client.StartRun(ctx, inflightReq)
		if err != nil {
			t.Fatalf("replay after in-flight: %v", err)
		}
		if !proto.Equal(firstResp, replayAfterInflight) {
			t.Fatalf("post-inflight replay mismatch: got %+v, want %+v", replayAfterInflight, firstResp)
		}
	})

	t.Run("mid_tx_rollback_leaves_no_row_and_allows_retry", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		const rollbackKey = "idem-e2e-rollback"
		env.runWrap.failCreate.Store(true)
		_, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: rollbackKey,
			ScopeId:        "repo/rollback",
			Objective:      "must roll back",
		})
		env.runWrap.failCreate.Store(false)
		if status.Code(err) != codes.Internal {
			t.Fatalf("StartRun mid-TX error code = %s, want Internal (err=%v)", status.Code(err), err)
		}

		opID := currentTestOperatorID(t)
		if _, getErr := env.store.GetIdempotencyKey(ctx, ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     opID,
			RPCMethod:      "/archite.v1.ArchiteuthisService/StartRun",
			IdempotencyKey: rollbackKey,
		}); !errors.Is(getErr, ports.ErrNotFound) {
			t.Fatalf("GetIdempotencyKey after rollback = %v, want ErrNotFound", getErr)
		}
		rolledBackRuns, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{ScopeId: "repo/rollback"})
		if err != nil {
			t.Fatalf("ListRuns(repo/rollback): %v", err)
		}
		if len(rolledBackRuns.GetRuns()) != 0 {
			t.Fatalf("expected 0 runs after rollback, got %d", len(rolledBackRuns.GetRuns()))
		}
		if _, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: rollbackKey,
			ScopeId:        "repo/rollback",
			Objective:      "succeeds after rollback",
		}); err != nil {
			t.Fatalf("StartRun retry after rollback: %v", err)
		}
	})

	t.Run("ttl_expiry_purges_without_tombstones", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		const ttlKey = "idem-e2e-ttl"
		ttlResp1, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: ttlKey,
			ScopeId:        "repo/ttl",
			Objective:      "before ttl",
		})
		if err != nil {
			t.Fatalf("StartRun(ttl): %v", err)
		}

		env.advance(ports.IdempotencyTTL - time.Minute)
		statsBefore, err := env.purger.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce before TTL: %v", err)
		}
		if statsBefore.IdempotencyDeleted != 0 {
			t.Fatalf("IdempotencyDeleted before TTL = %d, want 0", statsBefore.IdempotencyDeleted)
		}

		env.advance(2 * time.Minute)
		statsAfter, err := env.purger.PurgeOnce(ctx)
		if err != nil {
			t.Fatalf("PurgeOnce after TTL: %v", err)
		}
		if statsAfter.IdempotencyDeleted == 0 {
			t.Fatal("expected expired idempotency keys to be purged after 24h TTL")
		}

		var remainingRows int
		if err := env.db.Reader().QueryRowContext(
			ctx,
			`SELECT COUNT(*) FROM rpc_idempotency_keys WHERE idempotency_key = ?`,
			ttlKey,
		).Scan(&remainingRows); err != nil {
			t.Fatalf("count rpc_idempotency_keys: %v", err)
		}
		if remainingRows != 0 {
			t.Fatalf("expected 0 tombstones for %q, got %d", ttlKey, remainingRows)
		}

		ttlResp2, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: ttlKey,
			ScopeId:        "repo/ttl",
			Objective:      "after ttl reuse with different payload",
		})
		if err != nil {
			t.Fatalf("StartRun after TTL purge: %v", err)
		}
		if ttlResp2.GetRunId() == ttlResp1.GetRunId() {
			t.Fatalf("expected new run_id after TTL purge, got duplicate %s", ttlResp2.GetRunId())
		}
	})
}

func TestAcceptance_UnaryRunAPIsAndCrossTenantIsolation(t *testing.T) {
	t.Run("start_status_cancel_and_idempotent_repeat_cancel", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		sub, err := env.bus.SubscribeAll()
		if err != nil {
			t.Fatalf("bus.SubscribeAll: %v", err)
		}
		defer sub.Close()

		startResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "run-api-start-1",
			ScopeId:        "scope-alpha",
			Objective:      "first objective",
			RequestedTier:  architev1.ExecutionTier_EXECUTION_TIER_UNSPECIFIED,
		})
		if err != nil {
			t.Fatalf("StartRun: %v", err)
		}
		if startResp.GetState() != architev1.RunState_RUN_STATE_QUEUED ||
			startResp.GetEffectiveTier() != architev1.ExecutionTier_EXECUTION_TIER_STANDARD ||
			startResp.GetCreatedAtRunSeq() != 1 {
			t.Fatalf("unexpected StartRunResponse: %+v", startResp)
		}

		run1ID, err := identity.ParseBinaryUUID(startResp.GetRunId())
		if err != nil {
			t.Fatalf("ParseBinaryUUID(run_id): %v", err)
		}

		select {
		case busEv := <-sub.Events():
			if busEv.RunID != run1ID || busEv.RunSeq != 1 {
				t.Fatalf("unexpected bus event: run=%s seq=%d", busEv.RunID, busEv.RunSeq)
			}
			var wire architev1.ServerEvent
			if err := proto.Unmarshal(busEv.Payload, &wire); err != nil {
				t.Fatalf("unmarshal bus payload: %v", err)
			}
			if wire.GetRunState().GetState() != architev1.RunState_RUN_STATE_QUEUED ||
				wire.GetRunState().GetPreviousState() != architev1.RunState_RUN_STATE_UNSPECIFIED {
				t.Fatalf("unexpected RunStateChangedEvent: %+v", wire.GetRunState())
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for outbox dispatcher to publish StartRun event")
		}

		statusResp, err := env.client.GetRunStatus(ctx, &architev1.GetRunStatusRequest{RunId: startResp.GetRunId()})
		if err != nil {
			t.Fatalf("GetRunStatus: %v", err)
		}
		sum := statusResp.GetSummary()
		if sum.GetRunId() != startResp.GetRunId() ||
			sum.GetScopeId() != "scope-alpha" ||
			sum.GetObjective() != "first objective" ||
			sum.GetState() != architev1.RunState_RUN_STATE_QUEUED ||
			sum.GetEffectiveTier() != architev1.ExecutionTier_EXECUTION_TIER_STANDARD ||
			sum.GetLatestRunSeq() != 1 {
			t.Fatalf("unexpected RunSummary: %+v", sum)
		}

		cancelResp1, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: "run-api-cancel-1",
			RunId:          startResp.GetRunId(),
			Reason:         "operator aborted",
		})
		if err != nil {
			t.Fatalf("CancelRun #1: %v", err)
		}
		if cancelResp1.GetState() != architev1.RunState_RUN_STATE_CANCELLED || cancelResp1.GetSettledAtRunSeq() != 2 {
			t.Fatalf("unexpected CancelRunResponse #1: %+v", cancelResp1)
		}

		select {
		case busEv := <-sub.Events():
			if busEv.RunID != run1ID || busEv.RunSeq != 2 {
				t.Fatalf("unexpected cancel bus event: run=%s seq=%d", busEv.RunID, busEv.RunSeq)
			}
			var wire architev1.ServerEvent
			if err := proto.Unmarshal(busEv.Payload, &wire); err != nil {
				t.Fatalf("unmarshal cancel payload: %v", err)
			}
			if wire.GetRunState().GetState() != architev1.RunState_RUN_STATE_CANCELLED ||
				wire.GetRunState().GetPreviousState() != architev1.RunState_RUN_STATE_QUEUED ||
				wire.GetRunState().GetReason() != "operator aborted" {
				t.Fatalf("unexpected cancel RunStateChangedEvent: %+v", wire.GetRunState())
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for outbox dispatcher to publish CancelRun event")
		}

		cancelResp2, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: "run-api-cancel-2-idempotent",
			RunId:          startResp.GetRunId(),
			Reason:         "second attempt",
		})
		if err != nil {
			t.Fatalf("CancelRun #2 (CANCELLED -> CANCELLED): %v", err)
		}
		if cancelResp2.GetState() != architev1.RunState_RUN_STATE_CANCELLED || cancelResp2.GetSettledAtRunSeq() != 2 {
			t.Fatalf("unexpected idempotent CancelRunResponse #2: %+v", cancelResp2)
		}
		afterRepeat, err := env.client.GetRunStatus(ctx, &architev1.GetRunStatusRequest{RunId: startResp.GetRunId()})
		if err != nil {
			t.Fatalf("GetRunStatus after repeat cancel: %v", err)
		}
		if afterRepeat.GetSummary().GetLatestRunSeq() != 2 {
			t.Fatalf("LatestRunSeq after repeat cancel = %d, want 2", afterRepeat.GetSummary().GetLatestRunSeq())
		}
	})

	t.Run("cancel_rejects_terminal_runs_without_persisting_idempotency", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		completedRunID, err := identity.NewUUIDv7At(env.now())
		if err != nil {
			t.Fatal(err)
		}
		failedRunID, err := identity.NewUUIDv7At(env.now().Add(time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range []struct {
			id     identity.BinaryUUID
			status ports.RunStatus
		}{
			{id: completedRunID, status: ports.RunStatusCompleted},
			{id: failedRunID, status: ports.RunStatusFailed},
		} {
			if _, err := env.store.CreateRun(ctx, ports.CreateRunParams{
				TenantID:    identity.SoloLocalTenantUUID,
				RunID:       spec.id,
				Status:      spec.status,
				NextRunSeq:  3,
				CreatedAtUs: env.now().UnixMicro(),
			}); err != nil {
				t.Fatalf("CreateRun(%s): %v", spec.status, err)
			}
			badKey := "cancel-terminal-" + spec.id.String()
			_, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
				IdempotencyKey: badKey,
				RunId:          spec.id.String(),
				Reason:         "should fail",
			})
			if status.Code(err) != codes.FailedPrecondition {
				t.Fatalf("CancelRun(%s) code = %s, want FailedPrecondition (err=%v)", spec.status, status.Code(err), err)
			}
			if _, getErr := env.store.GetIdempotencyKey(ctx, ports.IdempotencyKey{
				TenantID:       identity.SoloLocalTenantUUID,
				OperatorID:     currentTestOperatorID(t),
				RPCMethod:      "/archite.v1.ArchiteuthisService/CancelRun",
				IdempotencyKey: badKey,
			}); !errors.Is(getErr, ports.ErrNotFound) {
				t.Fatalf("CancelRun(%s) persisted idempotency row: %v", spec.status, getErr)
			}
		}
	})

	t.Run("list_runs_filters_and_keyset_pagination", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		// Seed 7 runs: 1 cancelled scope-alpha, 2 terminal (completed/failed), 4 queued (alpha/beta/beta/alpha).
		cancelledResp, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
			IdempotencyKey: "list-seed-cancelled",
			ScopeId:        "scope-alpha",
			Objective:      "cancelled alpha",
		})
		if err != nil {
			t.Fatalf("StartRun(cancelled): %v", err)
		}
		if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: "list-cancel-1",
			RunId:          cancelledResp.GetRunId(),
			Reason:         "aborted",
		}); err != nil {
			t.Fatalf("CancelRun(cancelled): %v", err)
		}

		for idx, st := range []ports.RunStatus{ports.RunStatusCompleted, ports.RunStatusFailed} {
			env.advance(time.Millisecond)
			rid, idErr := identity.NewUUIDv7At(env.now())
			if idErr != nil {
				t.Fatal(idErr)
			}
			if _, err := env.store.CreateRun(ctx, ports.CreateRunParams{
				TenantID:    identity.SoloLocalTenantUUID,
				RunID:       rid,
				Status:      st,
				NextRunSeq:  3,
				CreatedAtUs: env.now().UnixMicro(),
			}); err != nil {
				t.Fatalf("CreateRun(terminal %d): %v", idx, err)
			}
		}

		for i, sc := range []string{"scope-alpha", "scope-beta", "scope-beta", "scope-alpha"} {
			env.advance(time.Millisecond)
			if _, err := env.client.StartRun(ctx, &architev1.StartRunRequest{
				IdempotencyKey: "list-seed-" + strconv.Itoa(i),
				ScopeId:        sc,
				Objective:      "list run " + strconv.Itoa(i),
			}); err != nil {
				t.Fatalf("StartRun(list seed %d): %v", i, err)
			}
		}

		badTier := architev1.ExecutionTier_EXECUTION_TIER_UNSPECIFIED
		if _, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{TierFilter: &badTier}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("ListRuns(tier=UNSPECIFIED) code = %s, want InvalidArgument", status.Code(err))
		}
		if _, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{States: []architev1.RunState{architev1.RunState_RUN_STATE_UNSPECIFIED}}); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("ListRuns(states=[UNSPECIFIED]) code = %s, want InvalidArgument", status.Code(err))
		}

		stdTier := architev1.ExecutionTier_EXECUTION_TIER_STANDARD
		alphaOnly, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{
			TierFilter: &stdTier,
			ScopeId:    "scope-alpha",
			States:     []architev1.RunState{architev1.RunState_RUN_STATE_QUEUED, architev1.RunState_RUN_STATE_CANCELLED},
		})
		if err != nil {
			t.Fatalf("ListRuns(filtered): %v", err)
		}
		if len(alphaOnly.GetRuns()) != 3 {
			t.Fatalf("filtered alpha count = %d, want 3", len(alphaOnly.GetRuns()))
		}
		for _, r := range alphaOnly.GetRuns() {
			if r.GetScopeId() != "scope-alpha" || r.GetEffectiveTier() != architev1.ExecutionTier_EXECUTION_TIER_STANDARD {
				t.Fatalf("unexpected filtered run: %+v", r)
			}
		}

		var walked []string
		var pageToken string
		for {
			page, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{
				PageSize:  2,
				PageToken: pageToken,
			})
			if err != nil {
				t.Fatalf("ListRuns(page_token=%q): %v", pageToken, err)
			}
			for _, r := range page.GetRuns() {
				walked = append(walked, r.GetRunId())
			}
			pageToken = page.GetNextPageToken()
			if pageToken == "" {
				break
			}
		}
		if len(walked) != 7 {
			t.Fatalf("paginated ListRuns count = %d, want 7", len(walked))
		}
		sortedWalked := slices.Clone(walked)
		slices.Sort(sortedWalked)
		if len(slices.Compact(sortedWalked)) != 7 {
			t.Fatalf("paginated ListRuns returned duplicate run IDs: %v", walked)
		}

		// Paginated order must equal non-paginated order (same ORDER BY).
		full, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{PageSize: 100})
		if err != nil {
			t.Fatalf("ListRuns(full): %v", err)
		}
		var fullOrder []string
		for _, r := range full.GetRuns() {
			fullOrder = append(fullOrder, r.GetRunId())
		}
		if !slices.Equal(walked, fullOrder) {
			t.Fatalf("paginated order diverges from full-list order:\n paginated=%v\n      full=%v", walked, fullOrder)
		}

		// Strict DESC by created_at_us (all seeds have distinct timestamps).
		var prevCreatedAtUs int64
		for i, id := range fullOrder {
			rid, err := identity.ParseBinaryUUID(id)
			if err != nil {
				t.Fatalf("ParseBinaryUUID(%s): %v", id, err)
			}
			var createdAtUs int64
			if err := env.db.Reader().QueryRowContext(
				ctx,
				`SELECT created_at_us FROM runs WHERE run_id = ?`,
				rid,
			).Scan(&createdAtUs); err != nil {
				t.Fatalf("query created_at_us for %s: %v", id, err)
			}
			if i > 0 && createdAtUs >= prevCreatedAtUs {
				t.Fatalf("order not strict DESC by created_at_us at idx %d: prev=%d current=%d (run %s)", i, prevCreatedAtUs, createdAtUs, id)
			}
			prevCreatedAtUs = createdAtUs
		}

		// Invalid page_token: ListRuns uses its own codec (decodeListRunsPageToken),
		// emitting InvalidArgument without an architeerr Reason. Distinct from
		// SyncRunSnapshot which returns FailedPrecondition + ReasonResyncRequired.
		for _, badTok := range []string{"not!valid!base64", "AAAA", "A", strings.Repeat("z", 200)} {
			_, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{
				PageSize:  2,
				PageToken: badTok,
			})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("ListRuns(page_token=%q) code = %s, want InvalidArgument (err=%v)", badTok, status.Code(err), err)
			}
			if _, extractErr := architeerr.FromError(err); !errors.Is(extractErr, architeerr.ErrNotArchiteError) {
				t.Fatalf("ListRuns(page_token=%q) FromError = %v, want ErrNotArchiteError", badTok, extractErr)
			}
		}
	})

	t.Run("cross_tenant_isolation", func(t *testing.T) {
		env := newAcceptanceEnv(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		_, foreignRunID := seedForeignTenantAndRun(t, env, env.now())
		if _, err := env.client.GetRunStatus(ctx, &architev1.GetRunStatusRequest{RunId: foreignRunID.String()}); status.Code(err) != codes.NotFound {
			t.Fatalf("GetRunStatus(foreign) code = %s, want NotFound", status.Code(err))
		}
		if _, err := env.client.CancelRun(ctx, &architev1.CancelRunRequest{
			IdempotencyKey: "cancel-foreign-1",
			RunId:          foreignRunID.String(),
			Reason:         "cross-tenant",
		}); status.Code(err) != codes.NotFound {
			t.Fatalf("CancelRun(foreign) code = %s, want NotFound", status.Code(err))
		}
		if _, getErr := env.store.GetIdempotencyKey(ctx, ports.IdempotencyKey{
			TenantID:       identity.SoloLocalTenantUUID,
			OperatorID:     currentTestOperatorID(t),
			RPCMethod:      "/archite.v1.ArchiteuthisService/CancelRun",
			IdempotencyKey: "cancel-foreign-1",
		}); !errors.Is(getErr, ports.ErrNotFound) {
			t.Fatalf("CancelRun(foreign) persisted idempotency row: %v", getErr)
		}
		if _, err := env.client.SyncRunSnapshot(ctx, &architev1.SyncRunSnapshotRequest{RunId: foreignRunID.String()}); status.Code(err) != codes.NotFound {
			t.Fatalf("SyncRunSnapshot(foreign) code = %s, want NotFound", status.Code(err))
		}
		allLocal, err := env.client.ListRuns(ctx, &architev1.ListRunsRequest{PageSize: 100})
		if err != nil {
			t.Fatalf("ListRuns(allLocal): %v", err)
		}
		for _, r := range allLocal.GetRuns() {
			if r.GetRunId() == foreignRunID.String() {
				t.Fatalf("foreign run %s leaked into SoloLocal ListRuns", foreignRunID)
			}
		}
	})
}
