// TINYGO: Send requests with wasi:http/client. The host makes the connection
// and terminates TLS, so Transport fields about connections are not used.

//go:build wasip3

package http

import (
	"errors"
	"io"
	"strconv"
	"strings"

	client "internal/wasi/http/v0.3.2/imports/wasi_http_client"
	types "internal/wasi/http/v0.3.2/imports/wasi_http_types"
	witAsync "internal/wit/async"
	witTypes "internal/wit/types"
)

// platformRoundTrip sends a validated request with wasi:http/client.
func platformRoundTrip(req *Request) (*Response, error) {
	wreq, err := wasiNewRequest(req)
	if err != nil {
		req.closeBody()
		return nil, err
	}

	result, err := wasiSend(req, wreq)
	if err != nil {
		return nil, err
	}
	if result.IsErr() {
		return nil, &wasiError{result.Err()}
	}
	return wasiReadResponse(req, result.Ok()), nil
}

func wasiNewRequest(req *Request) (*types.Request, error) {
	h := req.Header.Clone()
	if h == nil {
		h = make(Header)
	}
	if _, ok := h["User-Agent"]; !ok {
		h.Set("User-Agent", defaultUserAgent)
	}
	hasBody := req.Body != nil && req.Body != NoBody
	if req.ContentLength > 0 && hasBody {
		h.Set("Content-Length", strconv.FormatInt(req.ContentLength, 10))
	}
	if len(req.Trailer) > 0 {
		h.Del("Trailer")
	}
	fields, err := wasiFieldsFromHeader(h)
	if err != nil {
		return nil, err
	}

	contents := witTypes.None[*wasiByteStream]()
	var bodyWriter *wasiByteWriter
	if hasBody {
		w, r := types.MakeStreamU8()
		contents = witTypes.Some(r)
		bodyWriter = w
	}
	trailersWriter, trailersReader := types.MakeFutureResultOptionFieldsErrorCode()

	wreq, transmit := types.RequestNew(fields, contents, trailersReader, witTypes.None[*types.RequestOptions]())
	ok := false
	defer func() {
		if !ok {
			wreq.Drop()
			transmit.Drop()
			trailersWriter.Drop()
			if bodyWriter != nil {
				bodyWriter.Drop()
			}
		}
	}()

	if res := wreq.SetMethod(wasiMethod(req.Method)); res.IsErr() {
		return nil, errors.New("net/http: invalid method " + strconv.Quote(req.Method))
	}
	scheme := types.MakeSchemeHttp()
	if req.URL.Scheme == "https" {
		scheme = types.MakeSchemeHttps()
	}
	if res := wreq.SetScheme(witTypes.Some(scheme)); res.IsErr() {
		return nil, errors.New("net/http: invalid scheme")
	}
	// The authority is both the host to connect to and the Host header, so
	// req.Host cannot override the Host header.
	host := req.URL.Host
	if res := wreq.SetAuthority(witTypes.Some(host)); res.IsErr() {
		return nil, errors.New("net/http: invalid host " + strconv.Quote(host))
	}
	if res := wreq.SetPathWithQuery(witTypes.Some(req.URL.RequestURI())); res.IsErr() {
		return nil, errors.New("net/http: invalid path " + strconv.Quote(req.URL.RequestURI()))
	}

	// The host reads the body and the trailers only after send started, so
	// they are written from a goroutine.
	go func() {
		trailers := witTypes.Ok[witTypes.Option[*types.Fields], wasiErrorCode](witTypes.None[*types.Fields]())
		if bodyWriter != nil {
			if err := wasiCopyBody(bodyWriter, req.Body); err != nil {
				trailers = witTypes.Err[witTypes.Option[*types.Fields]](wasiInternalError(err.Error()))
			} else if len(req.Trailer) > 0 {
				if f, err := wasiFieldsFromHeader(req.Trailer); err == nil {
					trailers = witTypes.Ok[witTypes.Option[*types.Fields], wasiErrorCode](witTypes.Some(f))
				}
			}
			bodyWriter.Drop()
		}
		req.closeBody()
		trailersWriter.Write(trailers)
		// The transmit result must be read or the exchange does not end.
		transmit.TryRead()
	}()
	ok = true
	return wreq, nil
}

func wasiCopyBody(w *wasiByteWriter, body io.Reader) error {
	buf := make([]byte, 16*1024)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			if int(w.WriteAll(buf[:n])) < n {
				return errors.New("request body not read by the host")
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func wasiMethod(m string) types.Method {
	switch m {
	case "", MethodGet:
		return types.MakeMethodGet()
	case MethodHead:
		return types.MakeMethodHead()
	case MethodPost:
		return types.MakeMethodPost()
	case MethodPut:
		return types.MakeMethodPut()
	case MethodDelete:
		return types.MakeMethodDelete()
	case MethodConnect:
		return types.MakeMethodConnect()
	case MethodOptions:
		return types.MakeMethodOptions()
	case MethodTrace:
		return types.MakeMethodTrace()
	case MethodPatch:
		return types.MakeMethodPatch()
	}
	return types.MakeMethodOther(m)
}

// wasiSend calls client.send. If the request context is done first, the
// call is cancelled and the context error is returned.
func wasiSend(req *Request, wreq *types.Request) (result witTypes.Result[*types.Response, wasiErrorCode], err error) {
	ctx := req.Context()
	if ctx.Done() == nil {
		return client.Send(wreq), nil
	}

	// The cancel has to come from this thread. A one byte write to the wake
	// stream wakes it while it waits for the call.
	wakeWriter, wakeReader := types.MakeStreamU8()
	waitable, finish := wakeReader.StartRead()
	wake := &witAsync.Wake{Waitable: waitable}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			wakeWriter.Write([]byte{1})
		case <-done:
		}
		wakeWriter.Drop()
	}()

	defer func() {
		witAsync.SetWake(nil)
		close(done)
		finish(wake.Fired)
		if r := recover(); r != nil {
			if _, ok := r.(witAsync.Cancelled); !ok {
				panic(r)
			}
			err = ctx.Err()
		}
	}()
	witAsync.SetWake(wake)
	return client.Send(wreq), nil
}

func wasiReadResponse(req *Request, wresp *types.Response) *Response {
	code := int(wresp.GetStatusCode())
	headers := wresp.GetHeaders()
	resp := &Response{
		Status:        strconv.Itoa(code) + " " + StatusText(code),
		StatusCode:    code,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        wasiHeaderFromFields(headers),
		ContentLength: -1,
		Request:       req,
	}
	headers.Drop()
	if cl := resp.Header.Get("Content-Length"); cl != "" {
		if n, err := strconv.ParseInt(cl, 10, 64); err == nil && n >= 0 {
			resp.ContentLength = n
		}
	}
	if req.Method == MethodHead || code == StatusNoContent || code == StatusNotModified {
		resp.ContentLength = 0
	}
	for _, v := range resp.Header.Values("Trailer") {
		for _, k := range strings.Split(v, ",") {
			if k = strings.TrimSpace(k); k != "" {
				if resp.Trailer == nil {
					resp.Trailer = make(Header)
				}
				resp.Trailer[CanonicalHeaderKey(k)] = nil
			}
		}
	}

	resW, resR := types.MakeFutureResultUnitErrorCode()
	stream, trailers := types.ResponseConsumeBody(wresp, resR)
	resp.Body = &wasiBody{
		stream:   stream,
		trailers: trailers,
		res:      resW,
		trailer:  &resp.Trailer,
	}
	return resp
}
