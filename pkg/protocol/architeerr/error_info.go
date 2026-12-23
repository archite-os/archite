package architeerr

import (
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	Domain = "archite.v1"

	MetadataRetryAfterMS = "retry_after_ms"
	MetadataOldestSeq    = "oldest_seq"
	MetadataNewestSeq    = "newest_seq"

	DefaultRetryAfterMS int64 = 500
)

type Reason string

const (
	ReasonIdempotencyConflict     Reason = "ERROR_CODE_IDEMPOTENCY_CONFLICT"
	ReasonIdempotencyInProgress   Reason = "ERROR_CODE_IDEMPOTENCY_IN_PROGRESS"
	ReasonResyncRequired          Reason = "ERROR_CODE_RESYNC_REQUIRED"
	ReasonResumeOutOfWindow       Reason = "ERROR_CODE_RESUME_OUT_OF_WINDOW"
	ReasonPlatformTenantForbidden Reason = "ERROR_CODE_PLATFORM_TENANT_FORBIDDEN"
)

var (
	ErrNotArchiteError = errors.New("architeerr: not an archite ErrorInfo status")
	ErrUnknownDomain   = errors.New("architeerr: unknown ErrorInfo domain")
	ErrUnknownReason   = errors.New("architeerr: unknown ErrorInfo reason")
	ErrInvalidMetadata = errors.New("architeerr: invalid ErrorInfo metadata")
	ErrCodeMismatch    = errors.New("architeerr: gRPC code mismatches ErrorInfo reason")
)

type Info struct {
	Code     codes.Code
	Message  string
	Reason   Reason
	Domain   string
	Metadata map[string]string
}

func CodeForReason(reason Reason) (codes.Code, bool) {
	switch reason {
	case ReasonIdempotencyConflict:
		return codes.FailedPrecondition, true
	case ReasonIdempotencyInProgress:
		return codes.Aborted, true
	case ReasonResyncRequired:
		return codes.FailedPrecondition, true
	// TODO(spec): newestSeq >= oldestSeq is not currently validated; only
	// positivity (oldestSeq > 0 && newestSeq > 0) is enforced. Confirm the
	// semantic contract and add validation in a follow-up pass (see
	// docs/inbox/decisions.md "resume_out_of_window range").
	case ReasonResumeOutOfWindow:
		return codes.FailedPrecondition, true
	case ReasonPlatformTenantForbidden:
		return codes.PermissionDenied, true
	default:
		return codes.Unknown, false
	}
}

func NewStatus(reason Reason, msg string, metadata map[string]string) (*status.Status, error) {
	code, ok := CodeForReason(reason)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownReason, reason)
	}
	if err := validateReasonMetadata(reason, metadata); err != nil {
		return nil, err
	}

	var cloned map[string]string
	if len(metadata) > 0 {
		cloned = maps.Clone(metadata)
	}
	st, err := status.New(code, msg).WithDetails(&errdetails.ErrorInfo{
		Reason:   string(reason),
		Domain:   Domain,
		Metadata: cloned,
	})
	if err != nil {
		return nil, fmt.Errorf("architeerr: attach ErrorInfo: %w", err)
	}
	return st, nil
}

func NewStatusProto(reason Reason, msg string, metadata map[string]string) (*statuspb.Status, error) {
	st, err := NewStatus(reason, msg, metadata)
	if err != nil {
		return nil, err
	}
	return st.Proto(), nil
}

func NewError(reason Reason, msg string, metadata map[string]string) error {
	st, err := NewStatus(reason, msg, metadata)
	if err != nil {
		return err
	}
	return st.Err()
}

func IdempotencyConflictError(msg string) error {
	return NewError(ReasonIdempotencyConflict, defaultMsg(msg, "idempotency key reused with different request payload"), nil)
}

func IdempotencyInProgressError(msg string) error {
	return IdempotencyInProgressWithRetryError(msg, DefaultRetryAfterMS)
}

func IdempotencyInProgressWithRetryError(msg string, retryAfterMS int64) error {
	if retryAfterMS <= 0 {
		return fmt.Errorf("%w: %s must be > 0, got %d", ErrInvalidMetadata, MetadataRetryAfterMS, retryAfterMS)
	}
	return NewError(
		ReasonIdempotencyInProgress,
		defaultMsg(msg, "request with idempotency key is in progress"),
		map[string]string{MetadataRetryAfterMS: strconv.FormatInt(retryAfterMS, 10)},
	)
}

func ResyncRequiredError(msg string) error {
	return NewError(ReasonResyncRequired, defaultMsg(msg, "client state resync required"), nil)
}

func ResumeOutOfWindowError(msg string, oldestSeq, newestSeq int64) error {
	if oldestSeq <= 0 || newestSeq <= 0 {
		return fmt.Errorf("%w: sequence bounds must be > 0 (oldest=%d newest=%d)", ErrInvalidMetadata, oldestSeq, newestSeq)
	}
	return NewError(
		ReasonResumeOutOfWindow,
		defaultMsg(msg, "requested resume sequence is outside replay window"),
		map[string]string{
			MetadataOldestSeq: strconv.FormatInt(oldestSeq, 10),
			MetadataNewestSeq: strconv.FormatInt(newestSeq, 10),
		},
	)
}

func PlatformTenantForbiddenError(msg string) error {
	return NewError(ReasonPlatformTenantForbidden, defaultMsg(msg, "platform tenant access forbidden"), nil)
}

func FromError(err error) (Info, error) {
	if err == nil {
		return Info{}, ErrNotArchiteError
	}
	st, ok := status.FromError(err)
	if !ok {
		return Info{}, ErrNotArchiteError
	}
	return extractFromStatus(st)
}

func FromStatusProto(sp *statuspb.Status) (Info, error) {
	if sp == nil || sp.GetCode() <= 0 {
		return Info{}, ErrNotArchiteError
	}
	return extractFromStatus(status.FromProto(sp))
}

func HasReason(err error, reason Reason) bool {
	info, extractErr := FromError(err)
	return extractErr == nil && info.Reason == reason
}

func ValidateMetadata(metadata map[string]string) error {
	for k, v := range metadata {
		if k == "" {
			return fmt.Errorf("%w: empty metadata key", ErrInvalidMetadata)
		}
		if requiresPositiveDecimalInt(k) {
			if err := validatePositiveDecimalInt(v); err != nil {
				return fmt.Errorf("%w: key %q: %w", ErrInvalidMetadata, k, err)
			}
		}
	}
	return nil
}

func validateReasonMetadata(reason Reason, metadata map[string]string) error {
	if err := ValidateMetadata(metadata); err != nil {
		return err
	}
	switch reason {
	case ReasonIdempotencyInProgress:
		if _, ok := metadata[MetadataRetryAfterMS]; !ok {
			return fmt.Errorf("%w: %s requires %q", ErrInvalidMetadata, reason, MetadataRetryAfterMS)
		}
	// TODO(spec): newestSeq >= oldestSeq is not currently validated; only
	// positivity (oldestSeq > 0 && newestSeq > 0) is enforced. Confirm the
	// semantic contract and add validation in a follow-up pass (see
	// docs/inbox/decisions.md "resume_out_of_window range").
	case ReasonResumeOutOfWindow:
		if _, ok := metadata[MetadataOldestSeq]; !ok {
			return fmt.Errorf("%w: %s requires %q", ErrInvalidMetadata, reason, MetadataOldestSeq)
		}
	}
	return nil
}

func extractFromStatus(st *status.Status) (Info, error) {
	if st == nil || st.Code() == codes.OK {
		return Info{}, ErrNotArchiteError
	}

	var matched *errdetails.ErrorInfo
	for _, detail := range st.Details() {
		if detailErr, isErr := detail.(error); isErr {
			return Info{}, fmt.Errorf("%w: decode detail: %w", ErrNotArchiteError, detailErr)
		}
		ei, ok := detail.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		// Reject multiple ErrorInfo details fail-closed to prevent ambiguous reason routing.
		if matched != nil {
			return Info{}, fmt.Errorf("%w: multiple ErrorInfo details", ErrNotArchiteError)
		}
		matched = ei
	}
	if matched == nil {
		return Info{}, ErrNotArchiteError
	}
	if matched.GetDomain() != Domain {
		return Info{}, fmt.Errorf("%w: %q", ErrUnknownDomain, matched.GetDomain())
	}

	reason := Reason(matched.GetReason())
	expectedCode, ok := CodeForReason(reason)
	if !ok {
		return Info{}, fmt.Errorf("%w: %q", ErrUnknownReason, matched.GetReason())
	}
	if st.Code() != expectedCode {
		return Info{}, fmt.Errorf("%w: got %s want %s for %s", ErrCodeMismatch, st.Code(), expectedCode, reason)
	}

	rawMeta := matched.GetMetadata()
	if err := validateReasonMetadata(reason, rawMeta); err != nil {
		return Info{}, err
	}

	var cloned map[string]string
	if len(rawMeta) > 0 {
		cloned = maps.Clone(rawMeta)
	}
	return Info{
		Code:     st.Code(),
		Message:  st.Message(),
		Reason:   reason,
		Domain:   matched.GetDomain(),
		Metadata: cloned,
	}, nil
}

func requiresPositiveDecimalInt(key string) bool {
	return strings.HasSuffix(key, "_ms") || key == MetadataOldestSeq || key == MetadataNewestSeq
}

func validatePositiveDecimalInt(val string) error {
	if len(val) == 0 {
		return errors.New("empty value")
	}
	if val[0] < '1' || val[0] > '9' {
		return fmt.Errorf("must match ^[1-9][0-9]*$, got %q", val)
	}
	for i := 1; i < len(val); i++ {
		if val[i] < '0' || val[i] > '9' {
			return fmt.Errorf("must match ^[1-9][0-9]*$, got %q", val)
		}
	}
	n, err := strconv.ParseInt(val, 10, 64)
	if err != nil || n <= 0 {
		return fmt.Errorf("invalid positive int64 %q", val)
	}
	return nil
}

func defaultMsg(msg, fallback string) string {
	if msg != "" {
		return msg
	}
	return fallback
}
