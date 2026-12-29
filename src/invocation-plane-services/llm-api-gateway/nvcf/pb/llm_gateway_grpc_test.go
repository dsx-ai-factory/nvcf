package pb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var llmGatewayTestUnknownMarker = protoreflect.RawFields{0x08, 0x01}

type llmGatewayTestClientConn struct {
	ctx       context.Context
	method    string
	args      interface{}
	reply     interface{}
	opts      []grpc.CallOption
	invokeErr error
}

func (f *llmGatewayTestClientConn) Invoke(
	ctx context.Context,
	method string,
	args interface{},
	reply interface{},
	opts ...grpc.CallOption,
) error {
	f.ctx = ctx
	f.method = method
	f.args = args
	f.reply = reply
	f.opts = append([]grpc.CallOption(nil), opts...)

	if f.invokeErr != nil {
		return f.invokeErr
	}

	switch out := reply.(type) {
	case *AuthLlmInvokeResponse:
		out.ProtoReflect().SetUnknown(llmGatewayTestUnknownMarker)
	case *AuthLlmWorkerResponse:
		out.ProtoReflect().SetUnknown(llmGatewayTestUnknownMarker)
	default:
		return fmt.Errorf("unexpected reply type %T", reply)
	}
	return nil
}

func (f *llmGatewayTestClientConn) NewStream(
	context.Context,
	*grpc.StreamDesc,
	string,
	...grpc.CallOption,
) (grpc.ClientStream, error) {
	return nil, errors.New("unexpected NewStream call")
}

type llmGatewayTestClientCase struct {
	name          string
	method        string
	input         interface{}
	wantReplyType reflect.Type
	call          func(
		context.Context,
		LlmGatewayClient,
		interface{},
		...grpc.CallOption,
	) (interface{}, error)
}

func TestLlmGatewayClientMethods(t *testing.T) {
	invokeErr := errors.New("fake invoke failure")

	tests := []llmGatewayTestClientCase{
		{
			name:          "AuthLlmInvocation",
			method:        LlmGateway_AuthLlmInvocation_FullMethodName,
			input:         &AuthLlmInvokeRequest{},
			wantReplyType: reflect.TypeOf(&AuthLlmInvokeResponse{}),
			call: func(
				ctx context.Context,
				client LlmGatewayClient,
				in interface{},
				opts ...grpc.CallOption,
			) (interface{}, error) {
				out, err := client.AuthLlmInvocation(ctx, in.(*AuthLlmInvokeRequest), opts...)
				return out, err
			},
		},
		{
			name:          "AuthLlmWorker",
			method:        LlmGateway_AuthLlmWorker_FullMethodName,
			input:         &AuthLlmWorkerRequest{},
			wantReplyType: reflect.TypeOf(&AuthLlmWorkerResponse{}),
			call: func(
				ctx context.Context,
				client LlmGatewayClient,
				in interface{},
				opts ...grpc.CallOption,
			) (interface{}, error) {
				out, err := client.AuthLlmWorker(ctx, in.(*AuthLlmWorkerRequest), opts...)
				return out, err
			},
		},
	}

	for _, tt := range tests {
		tt := tt

		for _, returnError := range []bool{false, true} {
			returnError := returnError
			subtestName := "success"
			if returnError {
				subtestName = "error"
			}

			t.Run(tt.name+"/"+subtestName, func(t *testing.T) {
				conn := &llmGatewayTestClientConn{}
				if returnError {
					conn.invokeErr = invokeErr
				}

				client := NewLlmGatewayClient(conn)
				ctx := context.Background()
				userOpt := grpc.WaitForReady(true)

				got, err := tt.call(ctx, client, tt.input, userOpt)
				if returnError {
					if !errors.Is(err, invokeErr) {
						t.Fatalf("client call error = %v, want %v", err, invokeErr)
					}
					if got != nil && !reflect.ValueOf(got).IsNil() {
						t.Fatalf("client call response = %v, want nil", got)
					}
				} else {
					if err != nil {
						t.Fatalf("client call error = %v, want nil", err)
					}
					if got == nil {
						t.Fatal("client call response is nil")
					}
					if got != conn.reply {
						t.Fatalf("client call response = %p, want captured reply %p", got, conn.reply)
					}

					resp, ok := got.(proto.Message)
					if !ok {
						t.Fatalf("client call response type %T does not implement proto.Message", got)
					}
					if gotUnknown := resp.ProtoReflect().GetUnknown(); !bytes.Equal(
						[]byte(gotUnknown),
						[]byte(llmGatewayTestUnknownMarker),
					) {
						t.Fatalf("response unknown fields = %x, want %x", gotUnknown, llmGatewayTestUnknownMarker)
					}
				}

				if conn.ctx != ctx {
					t.Fatal("captured context does not match call context")
				}
				if conn.method != tt.method {
					t.Fatalf("captured method = %q, want %q", conn.method, tt.method)
				}
				if conn.args != tt.input {
					t.Fatalf("captured input = %p, want %p", conn.args, tt.input)
				}
				if reflect.TypeOf(conn.reply) != tt.wantReplyType {
					t.Fatalf(
						"captured output type = %v, want %v",
						reflect.TypeOf(conn.reply),
						tt.wantReplyType,
					)
				}
				if len(conn.opts) != 2 {
					t.Fatalf("captured call option count = %d, want 2", len(conn.opts))
				}
				if !reflect.DeepEqual(conn.opts[0], grpc.StaticMethod()) {
					t.Fatalf("first call option = %#v, want grpc.StaticMethod()", conn.opts[0])
				}
				if !reflect.DeepEqual(conn.opts[1], userOpt) {
					t.Fatalf("second call option = %#v, want %#v", conn.opts[1], userOpt)
				}
			})
		}
	}
}

type llmGatewayTestServer struct {
	UnimplementedLlmGatewayServer

	invocationResponse *AuthLlmInvokeResponse
	invocationErr      error
	workerResponse     *AuthLlmWorkerResponse
	workerErr          error

	calls       int
	lastMethod  string
	lastContext context.Context
	lastRequest interface{}
}

func (s *llmGatewayTestServer) AuthLlmInvocation(
	ctx context.Context,
	req *AuthLlmInvokeRequest,
) (*AuthLlmInvokeResponse, error) {
	s.calls++
	s.lastMethod = "AuthLlmInvocation"
	s.lastContext = ctx
	s.lastRequest = req
	return s.invocationResponse, s.invocationErr
}

func (s *llmGatewayTestServer) AuthLlmWorker(
	ctx context.Context,
	req *AuthLlmWorkerRequest,
) (*AuthLlmWorkerResponse, error) {
	s.calls++
	s.lastMethod = "AuthLlmWorker"
	s.lastContext = ctx
	s.lastRequest = req
	return s.workerResponse, s.workerErr
}

type llmGatewayTestUnaryHandler func(
	interface{},
	context.Context,
	func(interface{}) error,
	grpc.UnaryServerInterceptor,
) (interface{}, error)

type llmGatewayTestHandlerCase struct {
	name          string
	handler       llmGatewayTestUnaryHandler
	fullMethod    string
	serviceMethod string
	requestType   reflect.Type
	newService    func() (*llmGatewayTestServer, interface{})
}

func llmGatewayTestHandlerCases() []llmGatewayTestHandlerCase {
	return []llmGatewayTestHandlerCase{
		{
			name:          "AuthLlmInvocation",
			handler:       _LlmGateway_AuthLlmInvocation_Handler,
			fullMethod:    LlmGateway_AuthLlmInvocation_FullMethodName,
			serviceMethod: "AuthLlmInvocation",
			requestType:   reflect.TypeOf(&AuthLlmInvokeRequest{}),
			newService: func() (*llmGatewayTestServer, interface{}) {
				resp := &AuthLlmInvokeResponse{}
				return &llmGatewayTestServer{invocationResponse: resp}, resp
			},
		},
		{
			name:          "AuthLlmWorker",
			handler:       _LlmGateway_AuthLlmWorker_Handler,
			fullMethod:    LlmGateway_AuthLlmWorker_FullMethodName,
			serviceMethod: "AuthLlmWorker",
			requestType:   reflect.TypeOf(&AuthLlmWorkerRequest{}),
			newService: func() (*llmGatewayTestServer, interface{}) {
				resp := &AuthLlmWorkerResponse{}
				return &llmGatewayTestServer{workerResponse: resp}, resp
			},
		},
	}
}

func TestGeneratedUnaryHandlersDecodeFailure(t *testing.T) {
	decodeErr := errors.New("decode failed")

	for _, tt := range llmGatewayTestHandlerCases() {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			srv, _ := tt.newService()

			var decoded interface{}
			dec := func(v interface{}) error {
				decoded = v
				return decodeErr
			}

			result, err := tt.handler(srv, context.Background(), dec, nil)
			if result != nil {
				t.Fatalf("handler result = %v, want nil", result)
			}
			if !errors.Is(err, decodeErr) {
				t.Fatalf("handler error = %v, want %v", err, decodeErr)
			}
			if reflect.TypeOf(decoded) != tt.requestType {
				t.Fatalf("decoded type = %v, want %v", reflect.TypeOf(decoded), tt.requestType)
			}
			if srv.calls != 0 {
				t.Fatalf("service calls = %d, want 0", srv.calls)
			}
		})
	}
}

func TestGeneratedUnaryHandlersWithoutInterceptor(t *testing.T) {
	for _, tt := range llmGatewayTestHandlerCases() {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			srv, wantResponse := tt.newService()
			ctx := context.Background()

			var decoded interface{}
			dec := func(v interface{}) error {
				decoded = v
				return nil
			}

			result, err := tt.handler(srv, ctx, dec, nil)
			if err != nil {
				t.Fatalf("handler error = %v, want nil", err)
			}
			if result != wantResponse {
				t.Fatalf("handler result = %p, want %p", result, wantResponse)
			}
			if reflect.TypeOf(decoded) != tt.requestType {
				t.Fatalf("decoded type = %v, want %v", reflect.TypeOf(decoded), tt.requestType)
			}
			if srv.calls != 1 {
				t.Fatalf("service calls = %d, want 1", srv.calls)
			}
			if srv.lastMethod != tt.serviceMethod {
				t.Fatalf("service method = %q, want %q", srv.lastMethod, tt.serviceMethod)
			}
			if srv.lastRequest != decoded {
				t.Fatalf("service request = %p, want decoded request %p", srv.lastRequest, decoded)
			}
			if srv.lastContext != ctx {
				t.Fatal("service context does not match handler context")
			}
		})
	}
}

func TestGeneratedUnaryHandlersWithInterceptor(t *testing.T) {
	for _, tt := range llmGatewayTestHandlerCases() {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			srv, wantResponse := tt.newService()
			ctx := context.Background()

			var decoded interface{}
			dec := func(v interface{}) error {
				decoded = v
				return nil
			}

			var (
				interceptorCalls int
				handlerCalls     int
				info             *grpc.UnaryServerInfo
				interceptedReq   interface{}
			)
			interceptor := func(
				ctx context.Context,
				req interface{},
				serverInfo *grpc.UnaryServerInfo,
				handler grpc.UnaryHandler,
			) (interface{}, error) {
				interceptorCalls++
				info = serverInfo
				interceptedReq = req
				handlerCalls++
				return handler(ctx, req)
			}

			result, err := tt.handler(srv, ctx, dec, interceptor)
			if err != nil {
				t.Fatalf("handler error = %v, want nil", err)
			}
			if result != wantResponse {
				t.Fatalf("handler result = %p, want %p", result, wantResponse)
			}
			if interceptorCalls != 1 {
				t.Fatalf("interceptor calls = %d, want 1", interceptorCalls)
			}
			if handlerCalls != 1 {
				t.Fatalf("wrapped handler calls = %d, want 1", handlerCalls)
			}
			if info == nil {
				t.Fatal("interceptor received nil server info")
			}
			if info.Server != srv {
				t.Fatalf("interceptor server = %p, want %p", info.Server, srv)
			}
			if info.FullMethod != tt.fullMethod {
				t.Fatalf("interceptor full method = %q, want %q", info.FullMethod, tt.fullMethod)
			}
			if interceptedReq != decoded {
				t.Fatalf("intercepted request = %p, want decoded request %p", interceptedReq, decoded)
			}
			if srv.calls != 1 {
				t.Fatalf("service calls = %d, want 1", srv.calls)
			}
			if srv.lastMethod != tt.serviceMethod {
				t.Fatalf("service method = %q, want %q", srv.lastMethod, tt.serviceMethod)
			}
			if srv.lastRequest != decoded {
				t.Fatalf("service request = %p, want decoded request %p", srv.lastRequest, decoded)
			}
		})
	}
}

func TestUnimplementedLlmGatewayServerMethods(t *testing.T) {
	srv := UnimplementedLlmGatewayServer{}

	tests := []struct {
		name string
		call func() error
	}{
		{
			name: "AuthLlmInvocation",
			call: func() error {
				_, err := srv.AuthLlmInvocation(context.Background(), &AuthLlmInvokeRequest{})
				return err
			},
		},
		{
			name: "AuthLlmWorker",
			call: func() error {
				_, err := srv.AuthLlmWorker(context.Background(), &AuthLlmWorkerRequest{})
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.call()
			if got := status.Code(err); got != codes.Unimplemented {
				t.Fatalf("status code = %v, want %v", got, codes.Unimplemented)
			}
			if status.Convert(err).Message() == "" {
				t.Fatal("unimplemented status message is empty")
			}
		})
	}
}

func TestLlmGatewayServiceDescriptor(t *testing.T) {
	const (
		wantServiceName = "llm_gateway.LlmGateway"
		wantMetadata    = "llm_gateway.proto"
	)

	if got := LlmGateway_AuthLlmInvocation_FullMethodName; got != "/llm_gateway.LlmGateway/AuthLlmInvocation" {
		t.Fatalf("AuthLlmInvocation full method = %q", got)
	}
	if got := LlmGateway_AuthLlmWorker_FullMethodName; got != "/llm_gateway.LlmGateway/AuthLlmWorker" {
		t.Fatalf("AuthLlmWorker full method = %q", got)
	}

	desc := &LlmGateway_ServiceDesc
	if desc.ServiceName != wantServiceName {
		t.Fatalf("service name = %q, want %q", desc.ServiceName, wantServiceName)
	}
	if got, want := reflect.TypeOf(desc.HandlerType), reflect.TypeOf((*LlmGatewayServer)(nil)); got != want {
		t.Fatalf("handler type = %v, want %v", got, want)
	}
	if desc.Metadata != wantMetadata {
		t.Fatalf("service metadata = %q, want %q", desc.Metadata, wantMetadata)
	}
	if len(desc.Streams) != 0 {
		t.Fatalf("service stream count = %d, want 0", len(desc.Streams))
	}

	wantMethods := []struct {
		name       string
		fullMethod string
	}{
		{
			name:       "AuthLlmInvocation",
			fullMethod: LlmGateway_AuthLlmInvocation_FullMethodName,
		},
		{
			name:       "AuthLlmWorker",
			fullMethod: LlmGateway_AuthLlmWorker_FullMethodName,
		},
	}
	if len(desc.Methods) != len(wantMethods) {
		t.Fatalf("service method count = %d, want %d", len(desc.Methods), len(wantMethods))
	}

	for i, want := range wantMethods {
		method := desc.Methods[i]
		if method.MethodName != want.name {
			t.Fatalf("method[%d] name = %q, want %q", i, method.MethodName, want.name)
		}
		if method.Handler == nil {
			t.Fatalf("method[%d] handler is nil", i)
		}
		if got, wantFullMethod := desc.ServiceName+"/"+method.MethodName, strings.TrimPrefix(want.fullMethod, "/"); got != wantFullMethod {
			t.Fatalf("method[%d] full method = %q, want %q", i, got, wantFullMethod)
		}
	}
}

type llmGatewayTestRegistrar struct {
	desc *grpc.ServiceDesc
	impl interface{}
}

func (r *llmGatewayTestRegistrar) RegisterService(desc *grpc.ServiceDesc, impl interface{}) {
	r.desc = desc
	r.impl = impl
}

func TestRegisterLlmGatewayServer(t *testing.T) {
	srv := &llmGatewayTestServer{}
	registrar := &llmGatewayTestRegistrar{}

	RegisterLlmGatewayServer(registrar, srv)

	if registrar.desc != &LlmGateway_ServiceDesc {
		t.Fatalf("registered descriptor = %p, want %p", registrar.desc, &LlmGateway_ServiceDesc)
	}
	if registrar.impl != srv {
		t.Fatalf("registered implementation = %p, want %p", registrar.impl, srv)
	}
}
