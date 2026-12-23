package grpcserver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/archite-os/archite/pkg/protocol/architeerr"
	"github.com/archite-os/archite/server/internal/domain/identity"
	"github.com/archite-os/archite/server/internal/ports"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	MetadataTenantID   = "x-archite-tenant-id"
	MetadataOperatorID = "x-archite-operator-id"

	capabilitiesFullMethod = "/archite.v1.ArchiteuthisService/GetServerCapabilities"
	healthMethodPrefix     = "/grpc.health.v1.Health/"
)

type soloPeerAuthInfo struct {
	credentials.CommonAuthInfo
	uidOrSID string
}

func (soloPeerAuthInfo) AuthType() string {
	return "solo_peer"
}

type soloPeerCreds struct {
	base credentials.TransportCredentials
}

// NewSoloPeerCredentials wraps insecure local transport with peer UID extraction on ServerHandshake.
func NewSoloPeerCredentials() credentials.TransportCredentials {
	return &soloPeerCreds{base: insecure.NewCredentials()}
}

func (c *soloPeerCreds) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.base.ClientHandshake(ctx, authority, rawConn)
}

func (c *soloPeerCreds) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, baseInfo, err := c.base.ServerHandshake(rawConn)
	if err != nil {
		return nil, nil, err
	}
	uidOrSID, err := peerUIDOrSIDFromConn(rawConn)
	if err != nil {
		return nil, nil, err
	}
	if _, err := identity.DeriveSoloOperatorID(uidOrSID); err != nil {
		return nil, nil, err
	}
	secLevel := credentials.NoSecurity
	if baseInfo != nil {
		if common, ok := baseInfo.(interface{ GetCommonAuthInfo() credentials.CommonAuthInfo }); ok {
			secLevel = common.GetCommonAuthInfo().SecurityLevel
		}
	}
	return conn, soloPeerAuthInfo{
		CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: secLevel},
		uidOrSID:       uidOrSID,
	}, nil
}

func (c *soloPeerCreds) Info() credentials.ProtocolInfo {
	return c.base.Info()
}

func (c *soloPeerCreds) Clone() credentials.TransportCredentials {
	return &soloPeerCreds{base: c.base.Clone()}
}

func (c *soloPeerCreds) OverrideServerName(name string) error {
	return c.base.OverrideServerName(name) //nolint:staticcheck // Required by credentials.TransportCredentials interface.
}

type wrappedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedServerStream) Context() context.Context {
	return w.ctx
}

func SoloIdentityUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if isPublicMethod(info.FullMethod) {
			return handler(ctx, req)
		}
		principal, err := resolveSoloPrincipal(ctx)
		if err != nil {
			return nil, err
		}
		return handler(identity.WithPrincipal(ctx, principal), req)
	}
}

func SoloIdentityStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if isPublicMethod(info.FullMethod) {
			return handler(srv, ss)
		}
		principal, err := resolveSoloPrincipal(ss.Context())
		if err != nil {
			return err
		}
		return handler(srv, &wrappedServerStream{
			ServerStream: ss,
			ctx:          identity.WithPrincipal(ss.Context(), principal),
		})
	}
}

func isPublicMethod(fullMethod string) bool {
	return fullMethod == capabilitiesFullMethod || strings.HasPrefix(fullMethod, healthMethodPrefix)
}

func resolveSoloPrincipal(ctx context.Context) (identity.Principal, error) {
	md, _ := metadata.FromIncomingContext(ctx)

	if tenantVals := md.Get(MetadataTenantID); len(tenantVals) > 0 {
		if len(tenantVals) > 1 {
			return identity.Principal{}, status.Error(codes.InvalidArgument, "duplicate x-archite-tenant-id metadata")
		}
		rawTenant := tenantVals[0]
		if strings.EqualFold(rawTenant, "platform") || strings.EqualFold(rawTenant, identity.PlatformTenantUUID.String()) {
			return identity.Principal{}, architeerr.PlatformTenantForbiddenError("")
		}
		tid, err := identity.ParseTenantID(rawTenant)
		if err != nil {
			return identity.Principal{}, status.Error(codes.InvalidArgument, "invalid x-archite-tenant-id")
		}
		if tid == identity.PlatformTenantUUID {
			return identity.Principal{}, architeerr.PlatformTenantForbiddenError("")
		}
		if tid != identity.SoloLocalTenantUUID {
			return identity.Principal{}, status.Error(codes.PermissionDenied, "x-archite-tenant-id does not match solo-local tenant")
		}
	}

	var operatorID identity.OperatorID
	if opVals := md.Get(MetadataOperatorID); len(opVals) > 0 {
		if len(opVals) > 1 {
			return identity.Principal{}, status.Error(codes.InvalidArgument, "duplicate x-archite-operator-id metadata")
		}
		parsedOp, err := identity.ParseOperatorID(opVals[0])
		if err != nil {
			return identity.Principal{}, status.Error(codes.InvalidArgument, "invalid x-archite-operator-id")
		}
		operatorID = parsedOp
	} else {
		uidOrSID := peerUIDOrSIDFromContext(ctx)
		if uidOrSID == "" {
			var err error
			uidOrSID, err = currentUIDOrSID()
			if err != nil {
				return identity.Principal{}, status.Error(codes.Unauthenticated, "unable to determine local peer identity")
			}
		}
		derived, err := identity.DeriveSoloOperatorID(uidOrSID)
		if err != nil {
			return identity.Principal{}, status.Error(codes.Unauthenticated, "invalid local peer identity")
		}
		operatorID = derived
	}

	principal := identity.Principal{
		TenantID:   identity.SoloLocalTenantUUID,
		OperatorID: operatorID,
	}
	if err := principal.Validate(); err != nil {
		return identity.Principal{}, status.Error(codes.Unauthenticated, "invalid resolved principal")
	}
	return principal, nil
}

func peerUIDOrSIDFromContext(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.AuthInfo == nil {
		return ""
	}
	if info, ok := p.AuthInfo.(soloPeerAuthInfo); ok {
		return info.uidOrSID
	}
	return ""
}

func ValidateIdempotencyKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return status.Error(codes.InvalidArgument, "idempotency_key must not be empty")
	}
	if len(key) > ports.MaxIdempotencyKeyLen {
		return status.Error(codes.InvalidArgument, "idempotency_key exceeds max length")
	}
	return nil
}

func CanonicalRequestSHA256(msg proto.Message) (string, error) {
	if msg == nil || !msg.ProtoReflect().IsValid() {
		return "", errors.New("canonical request message must not be nil")
	}
	raw, err := (protojson.MarshalOptions{
		UseProtoNames:   true,
		EmitUnpopulated: false,
	}).Marshal(msg)
	if err != nil {
		return "", fmt.Errorf("marshal protojson: %w", err)
	}
	canonical, err := CanonicalizeJSON(raw)
	if err != nil {
		return "", fmt.Errorf("canonicalize json: %w", err)
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

// CanonicalizeJSON serializes valid JSON per RFC 8785 (JCS) using Go stdlib only.
func CanonicalizeJSON(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("decode json: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("unexpected trailing json tokens")
	}

	var buf bytes.Buffer
	if err := appendJCSValue(&buf, root); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func appendJCSValue(buf *bytes.Buffer, v any) error {
	switch val := v.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if val {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case string:
		appendJCSString(buf, val)
	case json.Number:
		return appendJCSNumber(buf, val.String())
	case float64:
		return appendJCSFloat64(buf, val)
	case []any:
		buf.WriteByte('[')
		for i, elem := range val {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := appendJCSValue(buf, elem); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		type keyEntry struct {
			key   string
			utf16 []uint16
		}
		entries := make([]keyEntry, 0, len(val))
		for k := range val {
			entries = append(entries, keyEntry{
				key:   k,
				utf16: utf16.Encode([]rune(k)),
			})
		}
		slices.SortFunc(entries, func(a, b keyEntry) int {
			return slices.Compare(a.utf16, b.utf16)
		})
		buf.WriteByte('{')
		for i, entry := range entries {
			if i > 0 {
				buf.WriteByte(',')
			}
			appendJCSString(buf, entry.key)
			buf.WriteByte(':')
			if err := appendJCSValue(buf, val[entry.key]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
	default:
		return fmt.Errorf("unsupported json type %T", v)
	}
	return nil
}

func appendJCSString(buf *bytes.Buffer, s string) {
	const hexLower = "0123456789abcdef"
	buf.WriteByte('"')
	for _, r := range s {
		switch r {
		case '"':
			buf.WriteString(`\"`)
		case '\\':
			buf.WriteString(`\\`)
		case '\b':
			buf.WriteString(`\b`)
		case '\f':
			buf.WriteString(`\f`)
		case '\n':
			buf.WriteString(`\n`)
		case '\r':
			buf.WriteString(`\r`)
		case '\t':
			buf.WriteString(`\t`)
		default:
			if r < 0x20 {
				buf.WriteString(`\u00`)
				buf.WriteByte(hexLower[(r>>4)&0x0f])
				buf.WriteByte(hexLower[r&0x0f])
			} else {
				var tmp [utf8.UTFMax]byte
				n := utf8.EncodeRune(tmp[:], r)
				buf.Write(tmp[:n])
			}
		}
	}
	buf.WriteByte('"')
}

func appendJCSNumber(buf *bytes.Buffer, numStr string) error {
	f, err := strconv.ParseFloat(numStr, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return fmt.Errorf("parse json number %q: %w", numStr, err)
	}
	return appendJCSFloat64(buf, f)
}

func appendJCSFloat64(buf *bytes.Buffer, f float64) error {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return errors.New("non-finite json number")
	}
	if f == 0 {
		buf.WriteByte('0')
		return nil
	}
	if f < 0 {
		buf.WriteByte('-')
		f = -f
	}

	s := strconv.FormatFloat(f, 'e', -1, 64)
	mantissa, expStr, found := strings.Cut(s, "e")
	if !found {
		return fmt.Errorf("unexpected float format %q", s)
	}
	exp, err := strconv.Atoi(expStr)
	if err != nil {
		return fmt.Errorf("parse float exponent %q: %w", expStr, err)
	}
	digits := strings.ReplaceAll(mantissa, ".", "")
	k := len(digits)
	n := exp + 1

	switch {
	case k <= n && n <= 21:
		buf.WriteString(digits)
		for i := 0; i < n-k; i++ {
			buf.WriteByte('0')
		}
	case 0 < n && n <= 21:
		buf.WriteString(digits[:n])
		buf.WriteByte('.')
		buf.WriteString(digits[n:])
	case -6 < n && n <= 0:
		buf.WriteString("0.")
		for i := 0; i < -n; i++ {
			buf.WriteByte('0')
		}
		buf.WriteString(digits)
	default:
		buf.WriteByte(digits[0])
		if k > 1 {
			buf.WriteByte('.')
			buf.WriteString(digits[1:])
		}
		buf.WriteByte('e')
		if exp >= 0 {
			buf.WriteByte('+')
			buf.WriteString(strconv.Itoa(exp))
		} else {
			buf.WriteByte('-')
			buf.WriteString(strconv.Itoa(-exp))
		}
	}
	return nil
}

type idempotencyLockKey struct {
	tenantID       identity.TenantID
	operatorID     identity.OperatorID
	rpcMethod      string
	idempotencyKey string
}

type keyLockTable struct {
	mu     sync.Mutex
	active map[idempotencyLockKey]struct{}
}

func newKeyLockTable() *keyLockTable {
	return &keyLockTable{
		active: make(map[idempotencyLockKey]struct{}),
	}
}

func (t *keyLockTable) TryLock(key idempotencyLockKey) (func(), bool) {
	t.mu.Lock()
	if _, exists := t.active[key]; exists {
		t.mu.Unlock()
		return nil, false
	}
	t.active[key] = struct{}{}
	t.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			delete(t.active, key)
			t.mu.Unlock()
		})
	}, true
}

func (t *keyLockTable) activeCount() int {
	t.mu.Lock()
	n := len(t.active)
	t.mu.Unlock()
	return n
}

type IdempotencyExecutor struct {
	store ports.IdempotencyStore
	locks *keyLockTable
	now   func() time.Time
}

func NewIdempotencyExecutor(store ports.IdempotencyStore, now func() time.Time) *IdempotencyExecutor {
	if now == nil {
		now = time.Now
	}
	return &IdempotencyExecutor{
		store: store,
		locks: newKeyLockTable(),
		now:   now,
	}
}

// ExecuteIdempotent enforces the 4-step mutation order: input validation -> identity -> single-flight & DB idempotency -> atomic TX.
func ExecuteIdempotent[Resp proto.Message](
	ctx context.Context,
	exec *IdempotencyExecutor,
	rpcMethod string,
	idempotencyKey string,
	req proto.Message,
	newResp func() Resp,
	validateInput func() error,
	mutate func(txCtx context.Context) (resp Resp, postCommit func(), err error),
) (Resp, error) {
	var zero Resp
	if exec == nil || exec.store == nil {
		return zero, status.Error(codes.Internal, "idempotency store is not configured")
	}
	if newResp == nil || mutate == nil {
		return zero, status.Error(codes.Internal, "idempotency callbacks must not be nil")
	}

	// Step 0: validate request fields before touching locks or rpc_idempotency_keys.
	if err := ValidateIdempotencyKey(idempotencyKey); err != nil {
		return zero, err
	}
	if validateInput != nil {
		if err := validateInput(); err != nil {
			return zero, err
		}
	}

	// Step 1: extract and validate authenticated Principal.
	principal, ok := identity.PrincipalFromContext(ctx)
	if !ok {
		return zero, status.Error(codes.Unauthenticated, "missing authenticated principal")
	}
	if principal.TenantID == identity.PlatformTenantUUID {
		return zero, architeerr.PlatformTenantForbiddenError("")
	}

	// Step 2: compute JCS SHA-256, acquire single-flight lock, and check DB fast-path.
	digest, err := CanonicalRequestSHA256(req)
	if err != nil {
		return zero, status.Errorf(codes.InvalidArgument, "canonicalize request: %v", err)
	}

	lockKey := idempotencyLockKey{
		tenantID:       principal.TenantID,
		operatorID:     principal.OperatorID,
		rpcMethod:      rpcMethod,
		idempotencyKey: idempotencyKey,
	}
	unlock, acquired := exec.locks.TryLock(lockKey)
	if !acquired {
		return zero, architeerr.IdempotencyInProgressError("")
	}
	defer unlock()

	storeKey := ports.IdempotencyKey{
		TenantID:       principal.TenantID,
		OperatorID:     principal.OperatorID,
		RPCMethod:      rpcMethod,
		IdempotencyKey: idempotencyKey,
	}
	nowUs := exec.now().UTC().UnixMicro()

	rec, getErr := exec.store.GetIdempotencyKey(ctx, storeKey)
	switch {
	case getErr == nil:
		if rec.ExpiresAtUs > nowUs {
			if rec.Status == ports.IdempotencyStatusInProgress {
				return zero, architeerr.IdempotencyInProgressError("")
			}
			if rec.RequestJCSSHA256 != digest {
				return zero, architeerr.IdempotencyConflictError("")
			}
			if rec.Status == ports.IdempotencyStatusCompleted {
				resp := newResp()
				if err := proto.Unmarshal(rec.ResponseBytes, resp); err != nil {
					return zero, status.Errorf(codes.Internal, "decode cached response: %v", err)
				}
				return resp, nil
			}
		}
	case !errors.Is(getErr, ports.ErrNotFound):
		return zero, mapIdempotencyStoreError(getErr)
	}

	// Step 3 (proofs: unimplemented stub) & Step 4: atomic domain mutation + outbox/replay + COMPLETED row.
	var createdResp Resp
	txRes, err := exec.store.ExecuteIdempotent(ctx, ports.IdempotentTxParams{
		Key:              storeKey,
		RequestJCSSHA256: digest,
		NowUs:            nowUs,
		TTL:              ports.IdempotencyTTL,
	}, func(txCtx context.Context) ([]byte, func(), error) {
		resp, postCommit, mutErr := mutate(txCtx)
		if mutErr != nil {
			return nil, nil, mutErr
		}
		rawBytes, marshalErr := proto.Marshal(resp)
		if marshalErr != nil {
			return nil, nil, status.Errorf(codes.Internal, "marshal response: %v", marshalErr)
		}
		createdResp = resp
		return rawBytes, postCommit, nil
	})
	if err != nil {
		return zero, mapIdempotencyStoreError(err)
	}

	if txRes.Replayed {
		resp := newResp()
		if err := proto.Unmarshal(txRes.ResponseBytes, resp); err != nil {
			return zero, status.Errorf(codes.Internal, "decode replayed response: %v", err)
		}
		return resp, nil
	}
	return createdResp, nil
}

func mapIdempotencyStoreError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	switch {
	case errors.Is(err, ports.ErrIdempotencyInProgress):
		return architeerr.IdempotencyInProgressError("")
	case errors.Is(err, ports.ErrIdempotencyConflict):
		return architeerr.IdempotencyConflictError("")
	case errors.Is(err, ports.ErrOutboxBackpressure):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, ports.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, ports.ErrInvalidInput):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, ports.ErrConflict):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Errorf(codes.Internal, "idempotency execution failed: %v", err)
	}
}
