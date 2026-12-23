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
)

func TestAcceptance_ErrorInfoRoundtripAndWireContract(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		errFn    func() error
		wantCode codes.Code
		wantRsn  architeerr.Reason
		wantMeta map[string]string
	}{
		{
			name:     "idempotency_conflict",
			errFn:    func() error { return architeerr.IdempotencyConflictError("") },
			wantCode: codes.FailedPrecondition,
			wantRsn:  architeerr.ReasonIdempotencyConflict,
		},
		{
			name:     "idempotency_in_progress_default_retry_500ms",
			errFn:    func() error { return architeerr.IdempotencyInProgressError("") },
			wantCode: codes.Aborted,
			wantRsn:  architeerr.ReasonIdempotencyInProgress,
			wantMeta: map[string]string{architeerr.MetadataRetryAfterMS: "500"},
		},
		{
			name:     "resync_required",
			errFn:    func() error { return architeerr.ResyncRequiredError("") },
			wantCode: codes.FailedPrecondition,
			wantRsn:  architeerr.ReasonResyncRequired,
		},
		{
			name:     "resume_out_of_window",
			errFn:    func() error { return architeerr.ResumeOutOfWindowError("", 5, 25) },
			wantCode: codes.FailedPrecondition,
			wantRsn:  architeerr.ReasonResumeOutOfWindow,
			wantMeta: map[string]string{
				architeerr.MetadataOldestSeq: "5",
				architeerr.MetadataNewestSeq: "25",
			},
		},
		{
			name:     "platform_tenant_forbidden",
			errFn:    func() error { return architeerr.PlatformTenantForbiddenError("") },
			wantCode: codes.PermissionDenied,
			wantRsn:  architeerr.ReasonPlatformTenantForbidden,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := tc.errFn()
			st, ok := status.FromError(err)
			if !ok {
				t.Fatalf("status.FromError(%v) = false", err)
			}
			if st.Code() != tc.wantCode {
				t.Fatalf("status code = %s, want %s", st.Code(), tc.wantCode)
			}

			var errorInfoCount int
			for _, d := range st.Details() {
				if ei, ok := d.(*errdetails.ErrorInfo); ok {
					errorInfoCount++
					if ei.GetDomain() != architeerr.Domain {
						t.Fatalf("ErrorInfo.Domain = %q, want %q", ei.GetDomain(), architeerr.Domain)
					}
					if ei.GetReason() != string(tc.wantRsn) {
						t.Fatalf("ErrorInfo.Reason = %q, want %q", ei.GetReason(), tc.wantRsn)
					}
				}
			}
			if errorInfoCount != 1 {
				t.Fatalf("ErrorInfo detail count = %d, want 1", errorInfoCount)
			}

			info, extractErr := architeerr.FromError(err)
			if extractErr != nil {
				t.Fatalf("FromError: %v", extractErr)
			}
			if info.Code != tc.wantCode || info.Domain != architeerr.Domain || info.Reason != tc.wantRsn {
				t.Fatalf("unexpected Info: %+v", info)
			}
			if len(info.Metadata) != len(tc.wantMeta) {
				t.Fatalf("metadata = %v, want %v", info.Metadata, tc.wantMeta)
			}
			for k, v := range tc.wantMeta {
				if info.Metadata[k] != v {
					t.Fatalf("metadata[%q] = %q, want %q", k, info.Metadata[k], v)
				}
			}

			// Roundtrip via SubscriptionErrorEvent wire payload.
			sp, spErr := architeerr.NewStatusProto(tc.wantRsn, info.Message, tc.wantMeta)
			if spErr != nil {
				t.Fatalf("NewStatusProto: %v", spErr)
			}
			wire, mErr := proto.Marshal(&architev1.ServerEvent{
				RunId:   "01950000-0000-7000-8000-000000000001",
				EventId: "01950000-0000-7000-8000-000000000002",
				RunSeq:  1,
				Event: &architev1.ServerEvent_SubscriptionError{
					SubscriptionError: &architev1.SubscriptionErrorEvent{
						RunId:  "01950000-0000-7000-8000-000000000001",
						Status: sp,
					},
				},
			})
			if mErr != nil {
				t.Fatalf("proto.Marshal: %v", mErr)
			}
			var decoded architev1.ServerEvent
			if uErr := proto.Unmarshal(wire, &decoded); uErr != nil {
				t.Fatalf("proto.Unmarshal: %v", uErr)
			}
			protoInfo, pErr := architeerr.FromStatusProto(decoded.GetSubscriptionError().GetStatus())
			if pErr != nil {
				t.Fatalf("FromStatusProto: %v", pErr)
			}
			if protoInfo.Reason != tc.wantRsn || protoInfo.Code != tc.wantCode {
				t.Fatalf("wire roundtrip mismatch: %+v", protoInfo)
			}
			if protoInfo.Message != info.Message {
				t.Fatalf("roundtrip Message = %q, want %q", protoInfo.Message, info.Message)
			}
			if len(protoInfo.Metadata) != len(tc.wantMeta) {
				t.Fatalf("roundtrip metadata = %v, want %v", protoInfo.Metadata, tc.wantMeta)
			}
			for k, v := range tc.wantMeta {
				if protoInfo.Metadata[k] != v {
					t.Fatalf("roundtrip metadata[%q] = %q, want %q", k, protoInfo.Metadata[k], v)
				}
			}
		})
	}

	t.Run("roundtrip_non_empty_message", func(t *testing.T) {
		t.Parallel()

		const customMsg = "custom operator-facing message"
		sp, err := architeerr.NewStatusProto(architeerr.ReasonResyncRequired, customMsg, nil)
		if err != nil {
			t.Fatalf("NewStatusProto: %v", err)
		}
		info, err := architeerr.FromStatusProto(sp)
		if err != nil {
			t.Fatalf("FromStatusProto: %v", err)
		}
		if info.Message != customMsg {
			t.Fatalf("Message = %q, want %q", info.Message, customMsg)
		}
		if info.Reason != architeerr.ReasonResyncRequired {
			t.Fatalf("Reason = %q, want %q", info.Reason, architeerr.ReasonResyncRequired)
		}
		if info.Code != codes.FailedPrecondition {
			t.Fatalf("Code = %s, want %s", info.Code, codes.FailedPrecondition)
		}
		if len(info.Metadata) != 0 {
			t.Fatalf("Metadata = %v, want empty", info.Metadata)
		}
	})
}

func TestAcceptance_DecimalIntMetadataGuard(t *testing.T) {
	t.Parallel()

	invalid := []string{
		"", "0", "00", "01", "0500", "-1", "+500", "500ms", " 500", "500 ", "5_00", "1.0",
		"9223372036854775808",
	}
	guardedKeys := []string{
		architeerr.MetadataRetryAfterMS,
		"custom_timeout_ms",
		architeerr.MetadataOldestSeq,
		architeerr.MetadataNewestSeq,
	}

	for _, key := range guardedKeys {
		for _, val := range invalid {
			meta := map[string]string{key: val}
			if err := architeerr.ValidateMetadata(meta); !errors.Is(err, architeerr.ErrInvalidMetadata) {
				t.Fatalf("ValidateMetadata(%v) = %v, want ErrInvalidMetadata", meta, err)
			}
		}
	}

	// Mixed maps: valid + invalid keys must fail closed as a whole.
	mixed := map[string]string{
		architeerr.MetadataRetryAfterMS: "500",
		architeerr.MetadataOldestSeq:    "bogus",
	}
	if err := architeerr.ValidateMetadata(mixed); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("ValidateMetadata(mixed) = %v, want ErrInvalidMetadata", err)
	}
	mixed2 := map[string]string{
		architeerr.MetadataOldestSeq:    "bogus",
		architeerr.MetadataRetryAfterMS: "500",
	}
	if err := architeerr.ValidateMetadata(mixed2); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("ValidateMetadata(mixed2) = %v, want ErrInvalidMetadata", err)
	}

	valid := map[string]string{
		architeerr.MetadataRetryAfterMS: "1",
		"custom_timeout_ms":             strconv.FormatInt(math.MaxInt64, 10),
		architeerr.MetadataOldestSeq:    "1",
		architeerr.MetadataNewestSeq:    "999999999",
		"human_label":                   "0500ms",
	}
	if err := architeerr.ValidateMetadata(valid); err != nil {
		t.Fatalf("ValidateMetadata(valid) = %v", err)
	}
}

func TestAcceptance_FailClosedExtractionAndHasReason(t *testing.T) {
	t.Parallel()

	if info, err := architeerr.FromError(nil); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("FromError(nil) = (%+v, %v), want ErrNotArchiteError", info, err)
	} else if info.Code != codes.OK || info.Reason != "" || info.Domain != "" || info.Message != "" || len(info.Metadata) != 0 {
		t.Fatalf("FromError(nil) info = %+v, want zero-value Info", info)
	}
	if info, err := architeerr.FromError(errors.New("plain")); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("FromError(plain) = (%+v, %v), want ErrNotArchiteError", info, err)
	} else if info.Code != codes.OK || info.Reason != "" || info.Domain != "" || info.Message != "" || len(info.Metadata) != 0 {
		t.Fatalf("FromError(plain) info = %+v, want zero-value Info", info)
	}

	if architeerr.HasReason(nil, architeerr.ReasonResyncRequired) {
		t.Fatal("HasReason(nil) must be false")
	}
	if architeerr.HasReason(errors.New("plain"), architeerr.ReasonResyncRequired) {
		t.Fatal("HasReason(plain) must be false")
	}
	if architeerr.HasReason(status.Error(codes.FailedPrecondition, "no details"), architeerr.ReasonResyncRequired) {
		t.Fatal("HasReason(no details) must be false")
	}

	// Forged status with mismatched gRPC code must fail closed.
	wrongCode, err := status.New(codes.FailedPrecondition, "wrong code").WithDetails(&errdetails.ErrorInfo{
		Reason:   string(architeerr.ReasonIdempotencyInProgress),
		Domain:   architeerr.Domain,
		Metadata: map[string]string{architeerr.MetadataRetryAfterMS: "500"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := architeerr.FromError(wrongCode.Err()); !errors.Is(err, architeerr.ErrCodeMismatch) {
		t.Fatalf("FromError(wrong code) = %v, want ErrCodeMismatch", err)
	}
	if architeerr.HasReason(wrongCode.Err(), architeerr.ReasonIdempotencyInProgress) {
		t.Fatal("HasReason must reject mismatched gRPC status code")
	}

	// Forged status with foreign domain must fail closed.
	wrongDomain, err := status.New(codes.FailedPrecondition, "wrong domain").WithDetails(&errdetails.ErrorInfo{
		Reason: string(architeerr.ReasonResyncRequired),
		Domain: "other.v1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := architeerr.FromStatusProto(wrongDomain.Proto()); !errors.Is(err, architeerr.ErrUnknownDomain) {
		t.Fatalf("FromStatusProto(wrong domain) = %v, want ErrUnknownDomain", err)
	}

	// Missing required metadata on forged status must fail closed.
	missingMeta, err := status.New(codes.Aborted, "missing retry").WithDetails(&errdetails.ErrorInfo{
		Reason: string(architeerr.ReasonIdempotencyInProgress),
		Domain: architeerr.Domain,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := architeerr.FromError(missingMeta.Err()); !errors.Is(err, architeerr.ErrInvalidMetadata) {
		t.Fatalf("FromError(missing retry_after_ms) = %v, want ErrInvalidMetadata", err)
	}

	if _, err := architeerr.FromStatusProto(&statuspb.Status{Code: int32(codes.OK)}); !errors.Is(err, architeerr.ErrNotArchiteError) {
		t.Fatalf("FromStatusProto(OK) = %v, want ErrNotArchiteError", err)
	}

	t.Run("multiple_error_info_details_rejected", func(t *testing.T) {
		t.Parallel()

		multi, err := status.New(codes.FailedPrecondition, "two details").WithDetails(
			&errdetails.ErrorInfo{
				Reason: string(architeerr.ReasonResyncRequired),
				Domain: architeerr.Domain,
			},
			&errdetails.ErrorInfo{
				Reason: string(architeerr.ReasonResyncRequired),
				Domain: architeerr.Domain,
			},
		)
		if err != nil {
			t.Fatalf("WithDetails: %v", err)
		}
		if _, err := architeerr.FromError(multi.Err()); !errors.Is(err, architeerr.ErrNotArchiteError) {
			t.Fatalf("FromError(2 ErrorInfo details) = %v, want ErrNotArchiteError", err)
		}
		if architeerr.HasReason(multi.Err(), architeerr.ReasonResyncRequired) {
			t.Fatal("HasReason must reject status with multiple ErrorInfo details")
		}
	})
}
