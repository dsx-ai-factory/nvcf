package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	echo "github.com/labstack/echo/v4"

	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/provider"
	"github.com/dsx-ai-factory/nvcf/src/invocation-plane-services/llm-gateway/requestctx"
)

type dispatchEstimateTestProvider struct {
	calls     int
	gotCtx    context.Context
	gotReqCtx *requestctx.RequestContext
	gotReq    *provider.ProxyRequest
	resp      *provider.ProxyResponse
	err       error
}

func (p *dispatchEstimateTestProvider) Proxy(
	ctx context.Context,
	reqCtx *requestctx.RequestContext,
	req *provider.ProxyRequest,
) (*provider.ProxyResponse, error) {
	p.calls++
	p.gotCtx = ctx
	p.gotReqCtx = reqCtx
	p.gotReq = req
	return p.resp, p.err
}

func newDispatchEstimateGatewayContext(method, target string) *GatewayContext {
	e := echo.New()
	req := httptest.NewRequest(method, target, nil)
	rec := httptest.NewRecorder()
	ec := e.NewContext(req, rec)
	return NewGatewayContext(ec)
}

func TestDispatchEstimatedProxyRequestForwardsKnownLengthAndResponse(t *testing.T) {
	c := newDispatchEstimateGatewayContext(http.MethodPost, "/v1/embeddings?x=1")
	reqCtx := new(requestctx.RequestContext)
	body := http.NoBody
	wantResp := &provider.ProxyResponse{
		StatusCode: http.StatusCreated,
		Header:     http.Header{"X-Upstream": []string{"ok"}},
	}

	fake := &dispatchEstimateTestProvider{resp: wantResp}
	h := &Handlers{proxyProvider: fake}

	resp, err := h.dispatchEstimatedProxyRequest(c, reqCtx, nil, body, 42, 7, 13)
	if err != nil {
		t.Fatalf("dispatchEstimatedProxyRequest returned error: %v", err)
	}
	if resp != wantResp {
		t.Fatalf("response = %#v, want passthrough %#v", resp, wantResp)
	}
	if fake.calls != 1 {
		t.Fatalf("provider calls = %d, want 1", fake.calls)
	}
	if fake.gotCtx != c.UserContext() {
		t.Fatal("provider context was not the gateway user context")
	}
	if fake.gotReqCtx != reqCtx {
		t.Fatalf("provider request context = %p, want %p", fake.gotReqCtx, reqCtx)
	}

	gotReq := fake.gotReq
	if gotReq == nil {
		t.Fatal("provider received nil ProxyRequest")
	}
	if gotReq.Method != http.MethodPost {
		t.Fatalf("Method = %q, want %q", gotReq.Method, http.MethodPost)
	}
	if gotReq.Path != stargatePath(c.Request().URL.Path) {
		t.Fatalf("Path = %q, want %q", gotReq.Path, stargatePath(c.Request().URL.Path))
	}
	if gotReq.RawQuery != "x=1" {
		t.Fatalf("RawQuery = %q, want %q", gotReq.RawQuery, "x=1")
	}
	if gotReq.Header == nil {
		t.Fatal("provider Header is nil; want initialized header map")
	}
	if got := gotReq.Header.Get(echo.HeaderContentLength); got != "42" {
		t.Fatalf("provider Content-Length = %q, want %q", got, "42")
	}
	if gotReq.Body != body {
		t.Fatal("provider Body was not passed through")
	}
	if gotReq.ContentLength != 42 {
		t.Fatalf("ContentLength = %d, want 42", gotReq.ContentLength)
	}
	if gotReq.InputTokens != 7 {
		t.Fatalf("InputTokens = %d, want 7", gotReq.InputTokens)
	}
	if gotReq.TokenEstimate != 13 {
		t.Fatalf("TokenEstimate = %d, want 13", gotReq.TokenEstimate)
	}
}

func TestDispatchEstimatedProxyRequestRemovesUnknownContentLength(t *testing.T) {
	c := newDispatchEstimateGatewayContext(http.MethodPost, "/v1/embeddings?x=1")
	reqCtx := new(requestctx.RequestContext)
	headers := make(http.Header)
	headers.Set(echo.HeaderContentLength, "123")
	headers.Set("X-Keep", "yes")

	wantResp := &provider.ProxyResponse{StatusCode: http.StatusOK}
	fake := &dispatchEstimateTestProvider{resp: wantResp}
	h := &Handlers{proxyProvider: fake}

	resp, err := h.dispatchEstimatedProxyRequest(c, reqCtx, headers, http.NoBody, -1, 3, 5)
	if err != nil {
		t.Fatalf("dispatchEstimatedProxyRequest returned error: %v", err)
	}
	if resp != wantResp {
		t.Fatalf("response = %#v, want passthrough %#v", resp, wantResp)
	}
	if fake.calls != 1 {
		t.Fatalf("provider calls = %d, want 1", fake.calls)
	}
	if got := headers.Get(echo.HeaderContentLength); got != "" {
		t.Fatalf("original Content-Length = %q, want removed", got)
	}
	if got := fake.gotReq.Header.Get(echo.HeaderContentLength); got != "" {
		t.Fatalf("provider Content-Length = %q, want removed", got)
	}
	if got := fake.gotReq.Header.Get("X-Keep"); got != "yes" {
		t.Fatalf("unrelated header = %q, want %q", got, "yes")
	}
	if fake.gotReq.ContentLength != -1 {
		t.Fatalf("ContentLength = %d, want -1", fake.gotReq.ContentLength)
	}
}

func TestDispatchEstimatedProxyRequestMapsProxyNotSupported(t *testing.T) {
	c := newDispatchEstimateGatewayContext(http.MethodPost, "/v1/embeddings?x=1")
	reqCtx := new(requestctx.RequestContext)
	fake := &dispatchEstimateTestProvider{err: provider.ErrProxyNotSupported}
	h := &Handlers{proxyProvider: fake}

	resp, err := h.dispatchEstimatedProxyRequest(c, reqCtx, make(http.Header), http.NoBody, 0, 0, 0)
	if resp != nil {
		t.Fatalf("response = %#v, want nil", resp)
	}
	httpErr, ok := err.(*echo.HTTPError)
	if !ok {
		t.Fatalf("error type = %T, want *echo.HTTPError", err)
	}
	if httpErr.Code != http.StatusNotImplemented {
		t.Fatalf("HTTP error code = %d, want %d", httpErr.Code, http.StatusNotImplemented)
	}
	if httpErr.Message != provider.ErrProxyNotSupported.Error() {
		t.Fatalf("HTTP error message = %v, want %q", httpErr.Message, provider.ErrProxyNotSupported.Error())
	}
	if fake.calls != 1 {
		t.Fatalf("provider calls = %d, want 1", fake.calls)
	}
}

func TestDispatchEstimatedProxyRequestMapsOtherProviderErrors(t *testing.T) {
	c := newDispatchEstimateGatewayContext(http.MethodPost, "/v1/embeddings?x=1")
	reqCtx := new(requestctx.RequestContext)
	providerErr := errors.New("upstream proxy failed")
	fake := &dispatchEstimateTestProvider{err: providerErr}
	h := &Handlers{proxyProvider: fake}

	resp, err := h.dispatchEstimatedProxyRequest(c, reqCtx, make(http.Header), http.NoBody, 0, 0, 0)
	if resp != nil {
		t.Fatalf("response = %#v, want nil", resp)
	}
	if err == nil {
		t.Fatal("dispatchEstimatedProxyRequest returned nil error")
	}
	wantErr := providerHTTPError(providerErr)
	if wantErr == nil {
		t.Fatal("providerHTTPError returned nil for non-nil provider error")
	}
	if err.Error() != wantErr.Error() {
		t.Fatalf("error = %q, want providerHTTPError result %q", err.Error(), wantErr.Error())
	}
	if fake.calls != 1 {
		t.Fatalf("provider calls = %d, want 1", fake.calls)
	}
}
