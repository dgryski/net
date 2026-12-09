// TINYGO: Helpers shared by the wasi:http client and server.

//go:build wasip3

package http

import (
	"io"
	"strconv"
	"strings"

	types "internal/wasi/http/v0.3.2/imports/wasi_http_types"
	witTypes "internal/wit/types"
)

type (
	wasiFields      = types.Fields
	wasiErrorCode   = types.ErrorCode
	wasiTrailers    = witTypes.Result[witTypes.Option[*types.Fields], types.ErrorCode]
	wasiUnitResult  = witTypes.Result[witTypes.Unit, types.ErrorCode]
	wasiByteStream  = witTypes.StreamReader[uint8]
	wasiByteWriter  = witTypes.StreamWriter[uint8]
	wasiTrailerRead = witTypes.FutureReader[wasiTrailers]
)

var wasiErrorNames = [...]string{
	"DNS-timeout",
	"DNS-error",
	"destination-not-found",
	"destination-unavailable",
	"destination-IP-prohibited",
	"destination-IP-unroutable",
	"connection-refused",
	"connection-terminated",
	"connection-timeout",
	"connection-read-timeout",
	"connection-write-timeout",
	"connection-limit-reached",
	"TLS-protocol-error",
	"TLS-certificate-error",
	"TLS-alert-received",
	"HTTP-request-denied",
	"HTTP-request-length-required",
	"HTTP-request-body-size",
	"HTTP-request-method-invalid",
	"HTTP-request-URI-invalid",
	"HTTP-request-URI-too-long",
	"HTTP-request-header-section-size",
	"HTTP-request-header-size",
	"HTTP-request-trailer-section-size",
	"HTTP-request-trailer-size",
	"HTTP-response-incomplete",
	"HTTP-response-header-section-size",
	"HTTP-response-header-size",
	"HTTP-response-body-size",
	"HTTP-response-trailer-section-size",
	"HTTP-response-trailer-size",
	"HTTP-response-transfer-coding",
	"HTTP-response-content-coding",
	"HTTP-response-timeout",
	"HTTP-upgrade-failed",
	"HTTP-protocol-error",
	"loop-detected",
	"configuration-error",
	"internal-error",
}

// wasiError is a wasi:http error-code as a Go error.
type wasiError struct {
	code wasiErrorCode
}

func (e *wasiError) Error() string {
	tag := e.code.Tag()
	name := "error-code " + strconv.Itoa(int(tag))
	if int(tag) < len(wasiErrorNames) {
		name = wasiErrorNames[tag]
	}
	switch tag {
	case types.ErrorCode_InternalError:
		if msg := e.code.InternalError(); msg.IsSome() {
			name += ": " + msg.Some()
		}
	case types.ErrorCode_DnsError:
		if rcode := e.code.DnsError().Rcode; rcode.IsSome() {
			name += ": " + rcode.Some()
		}
	}
	return "wasi:http: " + name
}

func (e *wasiError) Timeout() bool {
	switch e.code.Tag() {
	case types.ErrorCode_DnsTimeout, types.ErrorCode_ConnectionTimeout,
		types.ErrorCode_ConnectionReadTimeout, types.ErrorCode_ConnectionWriteTimeout,
		types.ErrorCode_HttpResponseTimeout:
		return true
	}
	return false
}

func (e *wasiError) Temporary() bool { return e.Timeout() }

func wasiInternalError(msg string) wasiErrorCode {
	return types.MakeErrorCodeInternalError(witTypes.Some(msg))
}

// wasiForbiddenHeader reports whether wasi:http rejects the header on a
// message. Host is sent as the authority instead.
func wasiForbiddenHeader(key string) bool {
	switch strings.ToLower(key) {
	case "host", "connection", "keep-alive", "te", "transfer-encoding", "upgrade", "http2-settings":
		return true
	}
	return strings.HasPrefix(strings.ToLower(key), "proxy-")
}

// wasiFieldsFromHeader converts h to fields and drops the forbidden headers.
func wasiFieldsFromHeader(h Header) (*wasiFields, error) {
	var entries []witTypes.Tuple2[string, []uint8]
	for k, vv := range h {
		if wasiForbiddenHeader(k) {
			continue
		}
		for _, v := range vv {
			entries = append(entries, witTypes.Tuple2[string, []uint8]{F0: k, F1: []byte(v)})
		}
	}
	res := types.FieldsFromList(entries)
	if res.IsErr() {
		return nil, &wasiHeaderError{res.Err()}
	}
	return res.Ok(), nil
}

type wasiHeaderError struct {
	err types.HeaderError
}

func (e *wasiHeaderError) Error() string {
	switch e.err.Tag() {
	case types.HeaderError_InvalidSyntax:
		return "wasi:http: invalid header syntax"
	case types.HeaderError_Forbidden:
		return "wasi:http: forbidden header"
	case types.HeaderError_Immutable:
		return "wasi:http: immutable headers"
	case types.HeaderError_SizeExceeded:
		return "wasi:http: header size exceeded"
	}
	return "wasi:http: header error"
}

// wasiHeaderFromFields copies fields into a Header with canonical keys.
func wasiHeaderFromFields(f *wasiFields) Header {
	h := make(Header)
	for _, e := range f.CopyAll() {
		k := CanonicalHeaderKey(e.F0)
		h[k] = append(h[k], string(e.F1))
	}
	return h
}

// wasiBody reads a wasi:http body stream. After the end of the stream it
// reads the trailers into trailer and resolves res.
type wasiBody struct {
	stream   *wasiByteStream
	trailers *wasiTrailerRead
	res      *witTypes.FutureWriter[wasiUnitResult]
	trailer  *Header
	err      error
	closed   bool
}

func (b *wasiBody) Read(p []byte) (int, error) {
	if b.closed {
		return 0, ErrBodyReadAfterClose
	}
	if b.err != nil {
		return 0, b.err
	}
	if len(p) == 0 {
		return 0, nil
	}
	for {
		n := b.stream.Read(p)
		if n > 0 {
			return int(n), nil
		}
		if b.stream.WriterDropped() {
			b.finish()
			return 0, b.err
		}
	}
}

// finish reads the trailers after the end of the body.
func (b *wasiBody) finish() {
	b.err = io.EOF
	b.stream.Drop()
	t, ok := b.trailers.TryRead()
	switch {
	case !ok:
	case t.IsErr():
		b.err = &wasiError{t.Err()}
	case t.Ok().IsSome():
		fields := t.Ok().Some()
		th := wasiHeaderFromFields(fields)
		fields.Drop()
		if b.trailer != nil {
			if *b.trailer == nil {
				*b.trailer = make(Header)
			}
			for k, vv := range th {
				(*b.trailer)[k] = vv
			}
		}
	}
	b.resolve(witTypes.Ok[witTypes.Unit, wasiErrorCode](witTypes.Unit{}))
}

func (b *wasiBody) resolve(v wasiUnitResult) {
	if b.res == nil {
		return
	}
	res := b.res
	b.res = nil
	// The host may read res only after the stream is closed.
	go res.Write(v)
}

func (b *wasiBody) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	if b.err == nil {
		b.err = ErrBodyReadAfterClose
		b.stream.Drop()
		b.trailers.Drop()
		b.resolve(witTypes.Ok[witTypes.Unit, wasiErrorCode](witTypes.Unit{}))
	}
	return nil
}
