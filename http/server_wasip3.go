// TINYGO: The host calls the wasi:http/handler export for each request, so
// ListenAndServe only registers the server. See listen and platformServe.

//go:build wasip3

package http

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"internal/wasi/http/v0.3.2/exports/export_wasi_http_handler"
	_ "internal/wasi/http/v0.3.2/exports/wit_exports"
	types "internal/wasi/http/v0.3.2/imports/wasi_http_types"
	witAsync "internal/wit/async"
	witTypes "internal/wit/types"
)

// Implemented in the runtime.
func runtime_mainStartedByRun() bool
func runtime_callMain()

type wasiResult = witTypes.Result[*types.Response, wasiErrorCode]

var errNoWASIHTTPHost = errors.New("http: no wasi:http host, the program was started by wasi:cli/run")

func init() {
	export_wasi_http_handler.HandleFunc = wasiHandleFirst
}

// wasiListener stands in for a listener. Accept blocks until Close.
type wasiListener struct {
	once   sync.Once
	closed chan struct{}
}

func (l *wasiListener) Accept() (net.Conn, error) {
	<-l.closed
	return nil, net.ErrClosed
}

func (l *wasiListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *wasiListener) Addr() net.Addr { return wasiAddr{} }

type wasiAddr struct{}

func (wasiAddr) Network() string { return "wasi:http" }
func (wasiAddr) String() string  { return "wasi:http/handler" }

// listen is called by ListenAndServe. The address is not used.
func listen(addr string) (net.Listener, error) {
	if runtime_mainStartedByRun() {
		return nil, errNoWASIHTTPHost
	}
	return &wasiListener{closed: make(chan struct{})}, nil
}

// The server that handles the wasi:http/handler calls.
var wasiServer struct {
	mu         sync.Mutex
	srv        *Server
	ctx        context.Context
	registered chan struct{}
	mainDone   chan struct{}
	startMain  sync.Once

	// serve is set by Serve, so that a program that never serves does not
	// link the server.
	serve func(*types.Request) wasiResult
}

func init() {
	wasiServer.registered = make(chan struct{})
	wasiServer.mainDone = make(chan struct{})
}

// platformServe is called by Serve. With a listener from listen it makes srv
// the server for the wasi:http/handler calls.
func (srv *Server) platformServe(l net.Listener, ctx context.Context) error {
	if _, ok := l.(*wasiListener); !ok {
		return nil
	}
	wasiServer.mu.Lock()
	defer wasiServer.mu.Unlock()
	if wasiServer.srv != nil && !wasiServer.srv.shuttingDown() {
		return errors.New("http: a server is already serving wasi:http")
	}
	first := wasiServer.srv == nil
	wasiServer.srv = srv
	wasiServer.ctx = ctx
	wasiServer.serve = wasiHandle
	if first {
		close(wasiServer.registered)
	}
	return nil
}

// wasiHandleFirst is the wasi:http/handler export. The first call starts
// main, and each call waits until main has called Serve.
func wasiHandleFirst(wreq *types.Request) wasiResult {
	wasiServer.startMain.Do(func() {
		if !runtime_mainStartedByRun() {
			go func() {
				runtime_callMain()
				close(wasiServer.mainDone)
			}()
		}
	})
	select {
	case <-wasiServer.registered:
	case <-wasiServer.mainDone:
		wreq.Drop()
		return witTypes.Err[*types.Response](wasiInternalError("main returned without serving"))
	}
	wasiServer.mu.Lock()
	serve := wasiServer.serve
	wasiServer.mu.Unlock()
	return serve(wreq)
}

// wasiHandle serves one wasi:http/handler call. It returns when the response
// headers are ready. The export stays alive until the handler returns.
func wasiHandle(wreq *types.Request) wasiResult {
	wasiServer.mu.Lock()
	srv, baseCtx := wasiServer.srv, wasiServer.ctx
	wasiServer.mu.Unlock()

	// Shutdown waits on listenerGroup, so an in-flight request holds it.
	srv.mu.Lock()
	if srv.shuttingDown() {
		srv.mu.Unlock()
		wreq.Drop()
		return witTypes.Err[*types.Response](types.MakeErrorCodeConnectionRefused())
	}
	srv.listenerGroup.Add(1)
	srv.mu.Unlock()

	ctx, cancel := context.WithCancel(baseCtx)
	req, err := wasiReadRequest(ctx, wreq)
	if err != nil {
		cancel()
		wasiRequestDone(srv)
		return witTypes.Err[*types.Response](types.MakeErrorCodeHttpRequestUriInvalid())
	}

	w := &wasiResponseWriter{
		srv:    srv,
		req:    req,
		header: make(Header),
		commit: make(chan wasiResult, 1),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer wasiRequestDone(srv)
		defer cancel()
		defer func() {
			if err := recover(); err != nil {
				if err != ErrAbortHandler {
					srv.logf("http: panic serving %s: %v", req.URL.Path, err)
				}
				w.abort()
			}
			req.Body.Close()
		}()
		serverHandler{srv}.ServeHTTP(w, req)
		w.finish()
	}()
	witAsync.Defer(func() { <-done })
	return <-w.commit
}

func wasiRequestDone(srv *Server) {
	srv.mu.Lock()
	srv.listenerGroup.Done()
	srv.mu.Unlock()
}

func wasiReadRequest(ctx context.Context, wreq *types.Request) (*Request, error) {
	// Everything that borrows wreq has to be read before consume-body.
	var method string
	m := wreq.GetMethod()
	switch m.Tag() {
	case types.Method_Get:
		method = MethodGet
	case types.Method_Head:
		method = MethodHead
	case types.Method_Post:
		method = MethodPost
	case types.Method_Put:
		method = MethodPut
	case types.Method_Delete:
		method = MethodDelete
	case types.Method_Connect:
		method = MethodConnect
	case types.Method_Options:
		method = MethodOptions
	case types.Method_Trace:
		method = MethodTrace
	case types.Method_Patch:
		method = MethodPatch
	default:
		method = m.Other()
	}
	uri := wreq.GetPathWithQuery().SomeOr("/")
	host := wreq.GetAuthority().SomeOr("")
	scheme := wreq.GetScheme()
	headers := wreq.GetHeaders()
	header := wasiHeaderFromFields(headers)
	headers.Drop()

	u, err := url.ParseRequestURI(uri)
	if err != nil {
		wreq.Drop()
		return nil, err
	}
	req := &Request{
		Method:        method,
		URL:           u,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        header,
		Host:          host,
		RequestURI:    uri,
		ContentLength: -1,
		ctx:           ctx,
	}
	if scheme.IsSome() && scheme.Some().Tag() == types.Scheme_Https {
		req.TLS = &tls.ConnectionState{ServerName: req.Host}
	}
	if cl := header.Get("Content-Length"); cl != "" {
		if n, err := strconv.ParseInt(cl, 10, 64); err == nil && n >= 0 {
			req.ContentLength = n
		}
	} else if method == MethodGet || method == MethodHead {
		req.ContentLength = 0
	}
	for _, v := range header.Values("Trailer") {
		for _, k := range strings.Split(v, ",") {
			if k = strings.TrimSpace(k); k != "" {
				if req.Trailer == nil {
					req.Trailer = make(Header)
				}
				req.Trailer[CanonicalHeaderKey(k)] = nil
			}
		}
	}

	resW, resR := types.MakeFutureResultUnitErrorCode()
	stream, trailers := types.RequestConsumeBody(wreq, resR)
	req.Body = &wasiBody{
		stream:   stream,
		trailers: trailers,
		res:      resW,
		trailer:  &req.Trailer,
	}
	return req, nil
}

// wasiResponseWriter buffers the start of the body like upstream. The headers
// are sent when the buffer is full, on Flush or when the handler returns.
type wasiResponseWriter struct {
	srv    *Server
	req    *Request
	header Header

	wroteHeader   bool
	status        int
	sentHeader    Header
	contentLength int64 // -1 if not declared
	written       int64
	bodyAllowed   bool
	buf           []byte

	committed bool
	commit    chan wasiResult
	body      *wasiByteWriter
	trailers  *witTypes.FutureWriter[wasiTrailers]
	gone      bool
}

func (w *wasiResponseWriter) Header() Header { return w.header }

func (w *wasiResponseWriter) WriteHeader(code int) {
	if w.wroteHeader {
		w.srv.logf("http: superfluous response.WriteHeader call")
		return
	}
	checkWriteHeaderCode(code)
	if code >= 100 && code <= 199 && code != StatusSwitchingProtocols {
		// wasi:http cannot send an interim response.
		return
	}
	w.wroteHeader = true
	w.status = code
	w.sentHeader = w.header.Clone()
	w.contentLength = -1
	if cl := w.sentHeader.Get("Content-Length"); cl != "" {
		if n, err := strconv.ParseInt(cl, 10, 64); err == nil && n >= 0 {
			w.contentLength = n
		} else {
			w.srv.logf("http: invalid Content-Length of %q", cl)
			w.sentHeader.Del("Content-Length")
		}
	}
	w.bodyAllowed = bodyAllowedForStatus(code) && w.req.Method != MethodHead
}

func (w *wasiResponseWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(StatusOK)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if w.req.Method == MethodHead {
		return len(p), nil
	}
	if !w.bodyAllowed {
		return 0, ErrBodyNotAllowed
	}
	if w.contentLength >= 0 && w.written+int64(len(p)) > w.contentLength {
		return 0, ErrContentLength
	}
	w.written += int64(len(p))
	if !w.committed {
		w.buf = append(w.buf, p...)
		if len(w.buf) >= bufferBeforeChunkingSize {
			if err := w.FlushError(); err != nil {
				return 0, err
			}
		}
		return len(p), nil
	}
	return w.send(p)
}

func (w *wasiResponseWriter) WriteString(s string) (int, error) {
	return w.Write([]byte(s))
}

func (w *wasiResponseWriter) send(p []byte) (int, error) {
	if w.gone {
		return 0, errors.New("http: client is gone")
	}
	n := int(w.body.WriteAll(p))
	if n < len(p) {
		w.gone = true
		return n, errors.New("http: client is gone")
	}
	return n, nil
}

func (w *wasiResponseWriter) Flush() {
	w.FlushError()
}

// FlushError sends the headers and the buffered body.
func (w *wasiResponseWriter) FlushError() error {
	if !w.wroteHeader {
		w.WriteHeader(StatusOK)
	}
	if !w.committed {
		if err := w.commitHeader(false); err != nil {
			return err
		}
	}
	if len(w.buf) > 0 {
		buf := w.buf
		w.buf = nil
		if _, err := w.send(buf); err != nil {
			return err
		}
	}
	return nil
}

// commitHeader creates the response and returns it from the export.
func (w *wasiResponseWriter) commitHeader(final bool) error {
	w.committed = true
	h := w.sentHeader
	if final && w.contentLength < 0 && w.bodyAllowed {
		h.Set("Content-Length", strconv.Itoa(len(w.buf)))
	}
	if _, ok := h["Content-Type"]; !ok && w.bodyAllowed && len(w.buf) > 0 && h.Get("Content-Encoding") == "" {
		h.Set("Content-Type", DetectContentType(w.buf))
	}
	if _, ok := h["Date"]; !ok {
		h.Set("Date", time.Now().UTC().Format(TimeFormat))
	}
	fields, err := wasiFieldsFromHeader(h)
	if err != nil {
		w.srv.logf("http: %v", err)
		w.commit <- witTypes.Err[*types.Response](wasiInternalError(err.Error()))
		w.gone = true
		return err
	}
	contents := witTypes.None[*wasiByteStream]()
	if w.bodyAllowed {
		bw, br := types.MakeStreamU8()
		contents = witTypes.Some(br)
		w.body = bw
	} else {
		w.buf = nil
	}
	tw, tr := types.MakeFutureResultOptionFieldsErrorCode()
	w.trailers = tw
	resp, transmit := types.ResponseNew(fields, contents, tr)
	// Reading the transmit result here would block until the export ends.
	transmit.Drop()
	if res := resp.SetStatusCode(uint16(w.status)); res.IsErr() {
		resp.Drop()
		w.commit <- witTypes.Err[*types.Response](wasiInternalError("invalid status code"))
		w.gone = true
		return errors.New("http: invalid status code")
	}
	w.commit <- witTypes.Ok[*types.Response, wasiErrorCode](resp)
	return nil
}

// finish completes the response after the handler returned.
func (w *wasiResponseWriter) finish() {
	if !w.wroteHeader {
		w.WriteHeader(StatusOK)
	}
	if !w.committed {
		if w.commitHeader(true) != nil {
			return
		}
	}
	if len(w.buf) > 0 && !w.gone {
		buf := w.buf
		w.buf = nil
		w.send(buf)
	}
	if w.body != nil {
		w.body.Drop()
	}
	trailers := witTypes.Ok[witTypes.Option[*types.Fields], wasiErrorCode](witTypes.None[*types.Fields]())
	if w.contentLength >= 0 && w.written < w.contentLength && w.bodyAllowed {
		trailers = witTypes.Err[witTypes.Option[*types.Fields]](types.MakeErrorCodeHttpResponseIncomplete())
	} else if t := w.trailerHeader(); len(t) > 0 {
		if f, err := wasiFieldsFromHeader(t); err == nil {
			trailers = witTypes.Ok[witTypes.Option[*types.Fields], wasiErrorCode](witTypes.Some(f))
		} else {
			w.srv.logf("http: %v", err)
		}
	}
	w.trailers.Write(trailers)
}

// trailerHeader collects the trailers declared in the Trailer header and
// the ones set with TrailerPrefix.
func (w *wasiResponseWriter) trailerHeader() Header {
	var t Header
	add := func(k string, vv []string) {
		if len(vv) == 0 {
			return
		}
		if t == nil {
			t = make(Header)
		}
		t[CanonicalHeaderKey(k)] = vv
	}
	for _, v := range w.sentHeader.Values("Trailer") {
		for _, k := range strings.Split(v, ",") {
			if k = strings.TrimSpace(k); k != "" {
				add(k, w.header.Values(k))
			}
		}
	}
	for k, vv := range w.header {
		if strings.HasPrefix(k, TrailerPrefix) {
			add(strings.TrimPrefix(k, TrailerPrefix), vv)
		}
	}
	return t
}

// abort ends the response after a panic in the handler.
func (w *wasiResponseWriter) abort() {
	if !w.committed {
		w.committed = true
		w.commit <- witTypes.Err[*types.Response](wasiInternalError("handler panic"))
		return
	}
	if w.body != nil {
		w.body.Drop()
	}
	if w.trailers != nil {
		w.trailers.Write(witTypes.Err[witTypes.Option[*types.Fields]](wasiInternalError("handler panic")))
	}
}
