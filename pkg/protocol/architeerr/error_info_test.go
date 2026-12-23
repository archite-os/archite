package architeerr_test

import (
	"errors"
	"math"
	"strconv"
	"testing"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	architev1 "github.com/archite-os/archite/pkg/protocol/gen/archite/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestRoundtripAllM3Reasons(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		errFn    func() error
		statusFn func() (*statuspb.Status, error)
		wantCode codes.Code
		wantRsn  architeerr.Reason
		wantMsg  string
		wantMeta map[string]string
	}{
		{
			name:  "idempotency_conflict",
			errFn: func() error { return architeerr.IdempotencyConflictError("payload mismatch") },
			statusFn: func() (*statuspb.Status, error) {
				return architeerr.NewStatusProto(architeerr.ReasonIdempotencyConflict, "payload mismatch", nil)
			},
			wantCode: codes.FailedPrecondition,
			wantRsn:  architeerr.ReasonIdempotencyConflict,
			wantMsg:  "payload mismatch",
		},
		{
			name:  "idempotency_in_progress",
			errFn: func() error { return architeerr.IdempotencyInProgressError("in flight") },
			statusFn: func() (*statuspb.Status, error) {
				return architeerr.NewStatusProto(
					architeerr.ReasonIdempotencyInProgress,
					"in flight",
					map[string]string{architeerr.MetadataRetryAfterMS: "500"},
				)
			},
			wantCode: codes.Aborted,
			wantRsn:  architeerr.ReasonIdempotencyInProgress,
			wantMsg:  "in flight",
			wantMeta: map[string]string{architeerr.MetadataRetryAfterMS: "500"},
		},
		{
			name:  "resync_required",
			errFn: func() error { return architeerr.ResyncRequiredError("token expired") },
			statusFn: func() (*statuspb.Status, error) {
				return architeerr.NewStatusProto(architeerr.ReasonResyncRequired, "token expired", nil)
			},
			wantCode: codes.FailedPrecondition,
			wantRsn:  architeerr.ReasonResyncRequired,
			wantMsg:  "token expired",
		},
		{
			name:  "resume_out_of_window",
			errFn: func() error { return architeerr.ResumeOutOfWindowError("out of window", 10, 42) },
			statusFn: func() (*statuspb.Status, error) {
				return architeerr.NewStatusProto(
					architeerr.ReasonResumeOutOfWindow,
					"out of window",
					map[string]string{
						architeerr.MetadataOldestSeq: "10",
						architeerr.MetadataNewestSeq: "42",
					},
				)
			},
			wantCode: codes.FailedPrecondition,
			wantRsn:  architeerr.ReasonResumeOutOfWindow,
			wantMsg:  "out of window",
			wantMeta: map[string]string{
				architeerr.MetadataOldestSeq: "10",
				architeerr.MetadataNewestSeq: "42",
			},
		},
		{
			name:  "platform_tenant_forbidden",
			errFn: func() error { return architeerr.PlatformTenantForbiddenError("platform forbidden") },
			statusFn: func() (*statuspb.Status, error) {
				return architeerr.NewStatusProto(architeerr.ReasonPlatformTenantForbidden, "platform forbidden", nil)
			},
			wantCode: codes.PermissionDenied,
			wantRsn:  architeerr.ReasonPlatformTenantForbidden,
			wantMsg:  "platform forbidden",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := tc.errFn()
			if err == nil {
				t.Fatal("expected non-nil error")
			}
			if !architeerr.HasReason(err, tc.wantRsn) {
				t.Fatalf("HasReason(%v, %q) = false", err, tc.wantRsn)
			}

			infoFromErr, extractErr := architeerr.FromError(err)
			if extractErr != nil {
				t.Fatalf("FromError failed: %v", extractErr)
			}
			assertInfoMatches(t, infoFromErr, tc.wantCode, tc.wantRsn, tc.wantMsg, tc.wantMeta)

			sp, spErr := tc.statusFn()
			if spErr != nil {
				t.Fatalf("NewStatusProto failed: %v", spErr)
			}

			// Verify wire serialization through ServerEvent.SubscriptionErrorEvent.
			ev := &architev1.ServerEvent{
				RunId:   "01950000-0000-7000-8000-000000000001",
				EventId: "01950000-0000-7000-8000-000000000002",
				RunSeq:  1,
				Event: &architev1.ServerEvent_SubscriptionError{
					SubscriptionError: &architev1.SubscriptionErrorEvent{
						RunId:  "01950000-0000-7000-8000-000000000001",
						Status: sp,
					},
				},
			}
			wire, marshalErr := proto.Marshal(ev)
			if marshalErr != nil {
				t.Fatalf("proto.Marshal(ServerEvent) failed: %v", marshalErr)
			}
			var decoded architev1.ServerEvent
			if unmarshalErr := proto.Unmarshal(wire, &decoded); unmarshalErr != nil {
				t.Fatalf("proto.Unmarshal(ServerEvent) failed: %v", unmarshalErr)
			}

			infoFromProto, protoExtractErr := architeerr.FromStatusProto(decoded.GetSubscriptionError().GetStatus())
			if protoExtractErr != nil {
				t.Fatalf("FromStatusProto failed: %v", protoExtractErr)
			}
			assertInfoMatches(t, infoFromProto, tc.wantCode, tc.wantRsn, tc.wantMsg, tc.wantMeta)
		})
	}
}

func TestResumeOutOfWindowAllowsOmittedNewestSeq(t *testing.T) {
	t.Parallel()

	sp, err := architeerr.NewStatusProto(
		architeerr.ReasonResumeOutOfWindow,
		"no events yet",
		map[string]string{architeerr.MetadataOldestSeq: "1"},
	)
	if err != nil {
		t.Fatalf("NewStatusProto failed: %v", err)
	}
	info, err := architeerr.FromStatusProto(sp)
	if err != nil {
		t.Fatalf("FromStatusProto failed: %v", err)
	}
	assertInfoMatches(t, info, codes.FailedPrecondition, architeerr.ReasonResumeOutOfWindow, "no events yet", map[string]string{
		architeerr.MetadataOldestSeq: "1",
	})
}

func TestConvenienceConstructorsDefaultMessagesAndRejectNonPositive(t *testing.T) {
	t.Parallel()

	if err := architeerr.IdempotencyConflictError(""); !architeerr.HasReason(err, architeerr.ReasonIdempotencyConflict) {
		t.Fatalf("expected conflict reason, got %v", err)
	}
	if err := architeerr.IdempotencyInProgressError(""); !architeerr.HasReason(err, architeerr.ReasonIdempotencyInProgress) {
		t.Fatalf("expected in-progress reason, got %v", err)
	}
	if err := architeerr.ResyncRequiredError(""); !architeerr.HasReason(err, architeerr.ReasonResyncRequired) {
		t.Fatalf("expected resync reason, got %v", err)
	}
	if err := architeerr.PlatformTenantForbiddenError(""); !architeerr.HasReason(err, architeerr.ReasonPlatformTenantForbidden) {
		t.Fatalf("expected platform forbidden reason, got %v", err)
	}

	if err := architeerr.IdempotencyInProgressWithRetryError("msg", 0); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("expected ErrInvalidMetadata for retryAfterMS=0, got %v", err)
	}
	if err := architeerr.IdempotencyInProgressWithRetryError("msg", -500); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("expected ErrInvalidMetadata for retryAfterMS=-500, got %v", err)
	}
	if err := architeerr.ResumeOutOfWindowError("msg", 0, 10); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("expected ErrInvalidMetadata for oldestSeq=0, got %v", err)
	}
	if err := architeerr.ResumeOutOfWindowError("msg", 1, 0); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("expected ErrInvalidMetadata for newestSeq=0, got %v", err)
	}
	if err := architeerr.ResumeOutOfWindowError("msg", -1, 10); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("expected ErrInvalidMetadata for oldestSeq=-1, got %v", err)
	}
}

func TestMetadataFormatGuard(t *testing.T) {
	t.Parallel()

	invalidValues := []string{
		"",
		"0",
		"0500",
		"00",
		"500ms",
		" 500",
		"500 ",
		"+500",
		"-1",
		"-500",
		"1.5",
		"500_0",
		"9223372036854775808",
		"9999999999999999999999999",
		"abc",
	}
	numericKeys := []string{
		architeerr.MetadataRetryAfterMS,
		"backoff_ms",
		architeerr.MetadataOldestSeq,
		architeerr.MetadataNewestSeq,
	}

	for _, key := range numericKeys {
		for _, val := range invalidValues {
			meta := map[string]string{key: val}
			if err := architeerr.ValidateMetadata(meta); !errors.Is(err, architeerr.ErrInvalidMetadata) {
				t.Fatalf("ValidateMetadata(%v) = %v, want ErrInvalidMetadata", meta, err)
			}

			reason := architeerr.ReasonResyncRequired
			switch key {
			case architeerr.MetadataRetryAfterMS:
				reason = architeerr.ReasonIdempotencyInProgress
			case architeerr.MetadataOldestSeq, architeerr.MetadataNewestSeq:
				reason = architeerr.ReasonResumeOutOfWindow
				if key == architeerr.MetadataNewestSeq {
					meta[architeerr.MetadataOldestSeq] = "1"
				}
			}

			if _, err := architeerr.NewStatus(reason, "bad meta", meta); !errors.Is(err, architeerr.ErrInvalidMetadata) {
				t.Fatalf("NewStatus(%s, %v) = %v, want ErrInvalidMetadata", reason, meta, err)
			}
			newErr := architeerr.NewError(reason, "bad meta", meta)
			if _, extractErr := architeerr.FromError(newErr); extractErr == nil {
				t.Fatalf("FromError(NewError(%s, %v)) unexpectedly succeeded", reason, meta)
			}

			// Verify extractor also rejects malformed metadata forged directly into wire proto.
			code, _ := architeerr.CodeForReason(reason)
			rawSt, rawErr := status.New(code, "forged").WithDetails(&errdetails.ErrorInfo{
				Reason:   string(reason),
				Domain:   architeerr.Domain,
				Metadata: meta,
			})
			if rawErr != nil {
				t.Fatalf("raw status build failed: %v", rawErr)
			}
			if _, err := architeerr.FromError(rawSt.Err()); !errors.Is(err, architeerr.ErrInvalidMetadata) {
				t.Fatalf("FromError(forged %v) = %v, want ErrInvalidMetadata", meta, err)
			}
			if _, err := architeerr.FromStatusProto(rawSt.Proto()); !errors.Is(err, architeerr.ErrInvalidMetadata) {
				t.Fatalf("FromStatusProto(forged %v) = %v, want ErrInvalidMetadata", meta, err)
			}
		}
	}

	if err := architeerr.ValidateMetadata(map[string]string{"": "1"}); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("expected ErrInvalidMetadata for empty key, got %v", err)
	}

	maxInt64 := strconv.FormatInt(math.MaxInt64, 10)
	validMeta := map[string]string{
		architeerr.MetadataRetryAfterMS: maxInt64,
		"jitter_ms":                     "1",
		architeerr.MetadataOldestSeq:    "1",
		architeerr.MetadataNewestSeq:    maxInt64,
		"non_numeric_hint":              "0500ms",
	}
	if err := architeerr.ValidateMetadata(validMeta); err != nil {
		t.Fatalf("ValidateMetadata(valid) failed: %v", err)
	}
}

func TestFailClosedRequiredMetadataUnknownReasonDomainAndCodeMismatch(t *testing.T) {
	t.Parallel()

	// Missing required metadata on construction and extraction.
	if _, err := architeerr.NewStatus(architeerr.ReasonIdempotencyInProgress, "missing retry", nil); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("expected ErrInvalidMetadata for missing retry_after_ms, got %v", err)
	}
	if _, err := architeerr.NewStatus(architeerr.ReasonResumeOutOfWindow, "missing oldest", nil); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("expected ErrInvalidMetadata for missing oldest_seq, got %v", err)
	}

	// Unknown reason on construction.
	if _, err := architeerr.NewStatus(architeerr.Reason("ERROR_CODE_UNKNOWN"), "unknown", nil); !errors.Is(err, architeerr.ErrUnknownReason) {
		t.Fatalf("expected ErrUnknownReason on NewStatus, got %v", err)
	}

	// Unknown reason on extraction.
	stUnknownReason, err := status.New(codes.FailedPrecondition, "bad").WithDetails(&errdetails.ErrorInfo{
		Reason: "ERROR_CODE_UNKNOWN",
		Domain: architeerr.Domain,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := architeerr.FromError(stUnknownReason.Err()); !errors.Is(err, architeerr.ErrUnknownReason) {
		t.Fatalf("expected ErrUnknownReason on FromError, got %v", err)
	}
	if _, err := architeerr.FromStatusProto(stUnknownReason.Proto()); !errors.Is(err, architeerr.ErrUnknownReason) {
		t.Fatalf("expected ErrUnknownReason on FromStatusProto, got %v", err)
	}

	// Unknown domain on extraction.
	for _, domain := range []string{"", "googleapis.com", "archite.v2"} {
		stDomain, err := status.New(codes.FailedPrecondition, "bad").WithDetails(&errdetails.ErrorInfo{
			Reason: string(architeerr.ReasonResyncRequired),
			Domain: domain,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := architeerr.FromError(stDomain.Err()); !errors.Is(err, architeerr.ErrUnknownDomain) {
			t.Fatalf("domain %q: expected ErrUnknownDomain, got %v", domain, err)
		}
		if _, err := architeerr.FromStatusProto(stDomain.Proto()); !errors.Is(err, architeerr.ErrUnknownDomain) {
			t.Fatalf("domain %q: expected ErrUnknownDomain from proto, got %v", domain, err)
		}
	}

	// Mismatched gRPC status code.
	stMismatch, err := status.New(codes.Internal, "wrong code").WithDetails(&errdetails.ErrorInfo{
		Reason: string(architeerr.ReasonIdempotencyConflict),
		Domain: architeerr.Domain,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := architeerr.FromError(stMismatch.Err()); !errors.Is(err, architeerr.ErrCodeMismatch) {
		t.Fatalf("expected ErrCodeMismatch, got %v", err)
	}

	// Multiple ErrorInfo details rejected fail-closed.
	ei := &errdetails.ErrorInfo{Reason: string(architeerr.ReasonResyncRequired), Domain: architeerr.Domain}
	stDup, err := status.New(codes.FailedPrecondition, "dup").WithDetails(ei, ei)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := architeerr.FromError(stDup.Err()); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("expected ErrNotArchiteError on duplicate ErrorInfo, got %v", err)
	}

	// Missing ErrorInfo, plain errors, nil, OK, and corrupt Any rejected.
	if _, err := architeerr.FromError(nil); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("expected ErrNotArchiteError for nil, got %v", err)
	}
	if _, err := architeerr.FromError(errors.New("plain")); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("expected ErrNotArchiteError for plain error, got %v", err)
	}
	if _, err := architeerr.FromError(status.Error(codes.FailedPrecondition, "no details")); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("expected ErrNotArchiteError without details, got %v", err)
	}
	if _, err := architeerr.FromStatusProto(nil); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("expected ErrNotArchiteError for nil proto, got %v", err)
	}
	if _, err := architeerr.FromStatusProto(&statuspb.Status{Code: int32(codes.OK)}); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("expected ErrNotArchiteError for OK proto, got %v", err)
	}
	corruptProto := &statuspb.Status{
		Code: int32(codes.FailedPrecondition),
		Details: []*anypb.Any{
			{TypeUrl: "type.googleapis.com/google.rpc.ErrorInfo", Value: []byte{0xff, 0xff}},
		},
	}
	if _, err := architeerr.FromStatusProto(corruptProto); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("expected ErrNotArchiteError for corrupt Any, got %v", err)
	}
}

func TestMetadataClonedAgainstCallerMutation(t *testing.T) {
	t.Parallel()

	meta := map[string]string{architeerr.MetadataRetryAfterMS: "500"}
	st, err := architeerr.NewStatus(architeerr.ReasonIdempotencyInProgress, "in flight", meta)
	if err != nil {
		t.Fatal(err)
	}
	meta[architeerr.MetadataRetryAfterMS] = "0"

	info, err := architeerr.FromError(st.Err())
	if err != nil {
		t.Fatalf("FromError failed after caller map mutation: %v", err)
	}
	if got := info.Metadata[architeerr.MetadataRetryAfterMS]; got != "500" {
		t.Fatalf("expected cloned metadata 500, got %q", got)
	}
}

func TestExtractInfoMetadataClonedForCaller(t *testing.T) {
	t.Parallel()

	err := architeerr.IdempotencyInProgressError("in flight")
	info1, err1 := architeerr.FromError(err)
	if err1 != nil {
		t.Fatalf("FromError #1: %v", err1)
	}
	if got := info1.Metadata[architeerr.MetadataRetryAfterMS]; got != "500" {
		t.Fatalf("initial metadata[retry_after_ms] = %q, want 500", got)
	}

	// Mutate the returned map; a subsequent FromError on the same err must
	// not observe the mutation (extraction clones metadata defensively).
	info1.Metadata[architeerr.MetadataRetryAfterMS] = "999"

	info2, err2 := architeerr.FromError(err)
	if err2 != nil {
		t.Fatalf("FromError #2: %v", err2)
	}
	if got := info2.Metadata[architeerr.MetadataRetryAfterMS]; got != "500" {
		t.Fatalf("metadata[retry_after_ms] after caller mutation = %q, want 500 (extractor must clone)", got)
	}
}

func assertInfoMatches(t *testing.T, info architeerr.Info, wantCode codes.Code, wantReason architeerr.Reason, wantMsg string, wantMeta map[string]string) {
	t.Helper()
	if info.Code != wantCode {
		t.Fatalf("Code = %s, want %s", info.Code, wantCode)
	}
	if info.Domain != architeerr.Domain {
		t.Fatalf("Domain = %q, want %q", info.Domain, architeerr.Domain)
	}
	if info.Reason != wantReason {
		t.Fatalf("Reason = %q, want %q", info.Reason, wantReason)
	}
	if info.Message != wantMsg {
		t.Fatalf("Message = %q, want %q", info.Message, wantMsg)
	}
	if len(info.Metadata) != len(wantMeta) {
		t.Fatalf("Metadata = %v, want %v", info.Metadata, wantMeta)
	}
	for k, v := range wantMeta {
		if info.Metadata[k] != v {
			t.Fatalf("Metadata[%q] = %q, want %q", k, info.Metadata[k], v)
		}
	}
}
