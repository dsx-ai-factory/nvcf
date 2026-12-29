package pb

import (
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func roundTripMessage(t *testing.T, src, dst proto.Message) {
	t.Helper()

	wire, err := proto.Marshal(src)
	if err != nil {
		t.Fatalf("proto.Marshal(%T) failed: %v", src, err)
	}
	if len(wire) == 0 {
		t.Fatalf("proto.Marshal(%T) produced an empty encoding", src)
	}

	if err := proto.Unmarshal(wire, dst); err != nil {
		t.Fatalf("proto.Unmarshal into %T failed: %v", dst, err)
	}
	if !proto.Equal(src, dst) {
		t.Fatalf("round trip mismatch for %T:\noriginal: %v\ndecoded:  %v", src, src, dst)
	}
}

func assertRawDescriptor(t *testing.T, raw []byte, path, wantPath []int) {
	t.Helper()

	if len(raw) == 0 {
		t.Fatal("Descriptor() returned empty raw descriptor bytes")
	}
	if !reflect.DeepEqual(path, wantPath) {
		t.Fatalf("Descriptor() path = %v, want %v", path, wantPath)
	}
}

func TestNilSafeGettersAndAbsentOptionalFields(t *testing.T) {
	var invokeReq *AuthLlmInvokeRequest
	if got := invokeReq.GetClientAuthorizationToken(); got != "" {
		t.Fatalf("nil AuthLlmInvokeRequest.GetClientAuthorizationToken() = %q, want empty", got)
	}
	if got := invokeReq.GetRoutingKey(); got != "" {
		t.Fatalf("nil AuthLlmInvokeRequest.GetRoutingKey() = %q, want empty", got)
	}

	var invokeResp *AuthLlmInvokeResponse
	if got := invokeResp.GetRoutingKey(); got != "" {
		t.Fatalf("nil AuthLlmInvokeResponse.GetRoutingKey() = %q, want empty", got)
	}
	if got := invokeResp.GetClientAuthSubject(); got != "" {
		t.Fatalf("nil AuthLlmInvokeResponse.GetClientAuthSubject() = %q, want empty", got)
	}
	if got := invokeResp.GetAuthContext(); got != nil {
		t.Fatalf("nil AuthLlmInvokeResponse.GetAuthContext() = %v, want nil", got)
	}
	if got := invokeResp.GetModelSpecs(); got != nil {
		t.Fatalf("nil AuthLlmInvokeResponse.GetModelSpecs() = %v, want nil", got)
	}
	if got := invokeResp.GetPriority(); got != 0 {
		t.Fatalf("nil AuthLlmInvokeResponse.GetPriority() = %d, want 0", got)
	}
	if got := invokeResp.GetAccountInputTokenRateLimit(); got != "" {
		t.Fatalf("nil AuthLlmInvokeResponse.GetAccountInputTokenRateLimit() = %q, want empty", got)
	}
	if got := invokeResp.GetAccountOutputTokenRateLimit(); got != "" {
		t.Fatalf("nil AuthLlmInvokeResponse.GetAccountOutputTokenRateLimit() = %q, want empty", got)
	}

	var spec *AuthLlmInvokeResponse_ModelSpec
	if got := spec.GetUris(); got != nil {
		t.Fatalf("nil ModelSpec.GetUris() = %v, want nil", got)
	}
	if got := spec.GetTokenRateLimit(); got != "" {
		t.Fatalf("nil ModelSpec.GetTokenRateLimit() = %q, want empty", got)
	}
	if got := spec.GetRoutingMethod(); got != "" {
		t.Fatalf("nil ModelSpec.GetRoutingMethod() = %q, want empty", got)
	}

	var workerReq *AuthLlmWorkerRequest
	if got := workerReq.GetWorkerToken(); got != "" {
		t.Fatalf("nil AuthLlmWorkerRequest.GetWorkerToken() = %q, want empty", got)
	}

	var workerResp *AuthLlmWorkerResponse
	if got := workerResp.GetRoutingKey(); got != "" {
		t.Fatalf("nil AuthLlmWorkerResponse.GetRoutingKey() = %q, want empty", got)
	}

	emptyResp := &AuthLlmInvokeResponse{}
	if emptyResp.GetPriority() != 0 {
		t.Fatalf("empty response priority = %d, want 0", emptyResp.GetPriority())
	}
	if emptyResp.GetAccountInputTokenRateLimit() != "" {
		t.Fatalf("empty response input limit = %q, want empty", emptyResp.GetAccountInputTokenRateLimit())
	}
	if emptyResp.GetAccountOutputTokenRateLimit() != "" {
		t.Fatalf("empty response output limit = %q, want empty", emptyResp.GetAccountOutputTokenRateLimit())
	}
	if emptyResp.GetAuthContext() != nil || emptyResp.GetModelSpecs() != nil {
		t.Fatal("empty response maps should be nil")
	}

	emptySpec := &AuthLlmInvokeResponse_ModelSpec{}
	if emptySpec.GetUris() != nil {
		t.Fatalf("empty ModelSpec uris = %v, want nil", emptySpec.GetUris())
	}
	if emptySpec.GetTokenRateLimit() != "" || emptySpec.GetRoutingMethod() != "" {
		t.Fatal("empty ModelSpec optional getters should return empty strings")
	}
}

func TestAuthLlmInvokeRequestMessageMethods(t *testing.T) {
	var req AuthLlmInvokeRequest

	rm := req.ProtoReflect()
	if !rm.IsValid() {
		t.Fatal("fresh AuthLlmInvokeRequest ProtoReflect() is invalid")
	}
	if got := rm.Descriptor().FullName(); got != "llm_gateway.AuthLlmInvokeRequest" {
		t.Fatalf("AuthLlmInvokeRequest descriptor name = %q", got)
	}
	req.ProtoMessage()

	req.ClientAuthorizationToken = "bearer-token-123"
	req.RoutingKey = "function-42"

	if got := req.GetClientAuthorizationToken(); got != "bearer-token-123" {
		t.Fatalf("GetClientAuthorizationToken() = %q", got)
	}
	if got := req.GetRoutingKey(); got != "function-42" {
		t.Fatalf("GetRoutingKey() = %q", got)
	}

	text := req.String()
	if text == "" || !strings.Contains(text, "bearer-token-123") || !strings.Contains(text, "function-42") {
		t.Fatalf("AuthLlmInvokeRequest.String() = %q, expected populated text", text)
	}

	raw, path := req.Descriptor()
	assertRawDescriptor(t, raw, path, []int{0})

	if got := req.ProtoReflect().Descriptor().FullName(); got != "llm_gateway.AuthLlmInvokeRequest" {
		t.Fatalf("second ProtoReflect() descriptor name = %q", got)
	}

	var decoded AuthLlmInvokeRequest
	roundTripMessage(t, &req, &decoded)
	if decoded.GetClientAuthorizationToken() != "bearer-token-123" || decoded.GetRoutingKey() != "function-42" {
		t.Fatalf("decoded request = %+v", decoded)
	}

	req.Reset()
	if !proto.Equal(&req, &AuthLlmInvokeRequest{}) {
		t.Fatalf("request after Reset() = %v, want empty", &req)
	}
	if req.GetClientAuthorizationToken() != "" || req.GetRoutingKey() != "" {
		t.Fatal("request getters returned values after Reset()")
	}
}

func TestAuthLlmInvokeResponseMessageMethods(t *testing.T) {
	var resp AuthLlmInvokeResponse

	rm := resp.ProtoReflect()
	if !rm.IsValid() {
		t.Fatal("fresh AuthLlmInvokeResponse ProtoReflect() is invalid")
	}
	if got := rm.Descriptor().FullName(); got != "llm_gateway.AuthLlmInvokeResponse" {
		t.Fatalf("AuthLlmInvokeResponse descriptor name = %q", got)
	}
	resp.ProtoMessage()

	zeroPriority := uint32(0)
	emptyInputLimit := ""
	outputLimit := "4096"
	emptySpecTokenLimit := ""
	modelRoutingMethod := "round_robin"

	modelA := &AuthLlmInvokeResponse_ModelSpec{
		Uris:           []string{"grpc://model-a:443", "https://model-a.example/v1"},
		TokenRateLimit: &emptySpecTokenLimit,
		RoutingMethod:  &modelRoutingMethod,
	}
	modelB := &AuthLlmInvokeResponse_ModelSpec{
		Uris: []string{"grpc://model-b:443"},
	}

	resp.RoutingKey = "route/primary"
	resp.ClientAuthSubject = "subject-123"
	resp.AuthContext = map[string]string{
		"tenant": "nvcf",
		"scope":  "llm",
	}
	resp.ModelSpecs = map[string]*AuthLlmInvokeResponse_ModelSpec{
		"model-a": modelA,
		"model-b": modelB,
	}
	resp.Priority = &zeroPriority
	resp.AccountInputTokenRateLimit = &emptyInputLimit
	resp.AccountOutputTokenRateLimit = &outputLimit

	if got := resp.GetRoutingKey(); got != "route/primary" {
		t.Fatalf("GetRoutingKey() = %q", got)
	}
	if got := resp.GetClientAuthSubject(); got != "subject-123" {
		t.Fatalf("GetClientAuthSubject() = %q", got)
	}
	if got := resp.GetAuthContext(); len(got) != 2 || got["tenant"] != "nvcf" || got["scope"] != "llm" {
		t.Fatalf("GetAuthContext() = %v", got)
	}
	if got := resp.GetModelSpecs(); len(got) != 2 || got["model-a"] == nil || got["model-b"] == nil {
		t.Fatalf("GetModelSpecs() = %v", got)
	}
	if resp.Priority == nil || resp.GetPriority() != 0 {
		t.Fatalf("priority pointer = %v, getter = %d", resp.Priority, resp.GetPriority())
	}
	if resp.AccountInputTokenRateLimit == nil || resp.GetAccountInputTokenRateLimit() != "" {
		t.Fatalf("input limit pointer = %v, getter = %q", resp.AccountInputTokenRateLimit, resp.GetAccountInputTokenRateLimit())
	}
	if resp.AccountOutputTokenRateLimit == nil || resp.GetAccountOutputTokenRateLimit() != outputLimit {
		t.Fatalf("output limit pointer = %v, getter = %q", resp.AccountOutputTokenRateLimit, resp.GetAccountOutputTokenRateLimit())
	}

	text := resp.String()
	if text == "" || !strings.Contains(text, "route/primary") || !strings.Contains(text, "subject-123") {
		t.Fatalf("AuthLlmInvokeResponse.String() = %q, expected populated text", text)
	}

	raw, path := resp.Descriptor()
	assertRawDescriptor(t, raw, path, []int{1})

	rm = resp.ProtoReflect()
	fields := rm.Descriptor().Fields()

	priorityFD := fields.ByName("priority")
	if priorityFD == nil {
		t.Fatal("priority field descriptor not found")
	}
	if !priorityFD.HasPresence() || !priorityFD.HasOptionalKeyword() {
		t.Fatal("priority should be a proto3 optional field with presence")
	}
	if priorityFD.ContainingOneof() == nil || !priorityFD.ContainingOneof().IsSynthetic() {
		t.Fatal("priority should belong to a synthetic oneof")
	}
	if !rm.Has(priorityFD) {
		t.Fatal("priority presence was lost")
	}
	if got := rm.Get(priorityFD).Uint(); got != 0 {
		t.Fatalf("reflected priority = %d, want 0", got)
	}

	inputLimitFD := fields.ByName("accountInputTokenRateLimit")
	if inputLimitFD == nil {
		t.Fatal("accountInputTokenRateLimit field descriptor not found")
	}
	if !inputLimitFD.HasPresence() || !rm.Has(inputLimitFD) {
		t.Fatal("accountInputTokenRateLimit presence was lost")
	}
	if got := rm.Get(inputLimitFD).String(); got != "" {
		t.Fatalf("reflected accountInputTokenRateLimit = %q, want empty", got)
	}

	authContextFD := fields.ByName("authContext")
	if authContextFD == nil || !authContextFD.IsMap() {
		t.Fatal("authContext should be a map field")
	}
	if authContextFD.MapKey().Kind() != protoreflect.StringKind ||
		authContextFD.MapValue().Kind() != protoreflect.StringKind {
		t.Fatalf("authContext map kinds = %v/%v", authContextFD.MapKey().Kind(), authContextFD.MapValue().Kind())
	}
	if got := rm.Get(authContextFD).Map().Len(); got != 2 {
		t.Fatalf("reflected authContext length = %d, want 2", got)
	}

	modelSpecsFD := fields.ByName("modelSpecs")
	if modelSpecsFD == nil || !modelSpecsFD.IsMap() {
		t.Fatal("modelSpecs should be a map field")
	}
	if modelSpecsFD.MapKey().Kind() != protoreflect.StringKind ||
		modelSpecsFD.MapValue().Kind() != protoreflect.MessageKind {
		t.Fatalf("modelSpecs map kinds = %v/%v", modelSpecsFD.MapKey().Kind(), modelSpecsFD.MapValue().Kind())
	}
	if got := modelSpecsFD.MapValue().Message().FullName(); got != "llm_gateway.AuthLlmInvokeResponse.ModelSpec" {
		t.Fatalf("modelSpecs map value type = %q", got)
	}
	if got := rm.Get(modelSpecsFD).Map().Len(); got != 2 {
		t.Fatalf("reflected modelSpecs length = %d, want 2", got)
	}

	var decoded AuthLlmInvokeResponse
	roundTripMessage(t, &resp, &decoded)

	if decoded.Priority == nil || *decoded.Priority != 0 {
		t.Fatalf("decoded priority pointer = %v", decoded.Priority)
	}
	if decoded.AccountInputTokenRateLimit == nil || *decoded.AccountInputTokenRateLimit != "" {
		t.Fatalf("decoded input limit pointer = %v", decoded.AccountInputTokenRateLimit)
	}
	if decoded.AccountOutputTokenRateLimit == nil || *decoded.AccountOutputTokenRateLimit != outputLimit {
		t.Fatalf("decoded output limit pointer = %v", decoded.AccountOutputTokenRateLimit)
	}
	if decoded.GetAuthContext()["tenant"] != "nvcf" || decoded.GetAuthContext()["scope"] != "llm" {
		t.Fatalf("decoded authContext = %v", decoded.GetAuthContext())
	}

	decodedModelA, ok := decoded.GetModelSpecs()["model-a"]
	if !ok || decodedModelA == nil {
		t.Fatalf("decoded model-a missing: %v", decoded.GetModelSpecs())
	}
	if !reflect.DeepEqual(decodedModelA.GetUris(), modelA.Uris) {
		t.Fatalf("decoded model-a uris = %v, want %v", decodedModelA.GetUris(), modelA.Uris)
	}
	if decodedModelA.TokenRateLimit == nil || *decodedModelA.TokenRateLimit != "" {
		t.Fatalf("decoded model-a token rate limit pointer = %v", decodedModelA.TokenRateLimit)
	}
	if decodedModelA.GetRoutingMethod() != modelRoutingMethod {
		t.Fatalf("decoded model-a routing method = %q", decodedModelA.GetRoutingMethod())
	}

	resp.Reset()
	if !proto.Equal(&resp, &AuthLlmInvokeResponse{}) {
		t.Fatalf("response after Reset() = %v, want empty", &resp)
	}
	if resp.Priority != nil || resp.AccountInputTokenRateLimit != nil || resp.AccountOutputTokenRateLimit != nil {
		t.Fatal("optional fields were not cleared by Reset()")
	}
	if resp.AuthContext != nil || resp.ModelSpecs != nil {
		t.Fatal("maps were not cleared by Reset()")
	}
}

func TestAuthLlmInvokeResponseModelSpecMessageMethods(t *testing.T) {
	var spec AuthLlmInvokeResponse_ModelSpec

	sm := spec.ProtoReflect()
	if !sm.IsValid() {
		t.Fatal("fresh ModelSpec ProtoReflect() is invalid")
	}
	if got := sm.Descriptor().FullName(); got != "llm_gateway.AuthLlmInvokeResponse.ModelSpec" {
		t.Fatalf("ModelSpec descriptor name = %q", got)
	}
	spec.ProtoMessage()

	emptyTokenLimit := ""
	routingMethod := "consistent_hash"
	spec.Uris = []string{"grpc://spec-a:443", "grpc://spec-b:443"}
	spec.TokenRateLimit = &emptyTokenLimit
	spec.RoutingMethod = &routingMethod

	if got := spec.GetUris(); !reflect.DeepEqual(got, []string{"grpc://spec-a:443", "grpc://spec-b:443"}) {
		t.Fatalf("GetUris() = %v", got)
	}
	if spec.TokenRateLimit == nil || spec.GetTokenRateLimit() != "" {
		t.Fatalf("token rate limit pointer = %v, getter = %q", spec.TokenRateLimit, spec.GetTokenRateLimit())
	}
	if spec.RoutingMethod == nil || spec.GetRoutingMethod() != routingMethod {
		t.Fatalf("routing method pointer = %v, getter = %q", spec.RoutingMethod, spec.GetRoutingMethod())
	}

	text := spec.String()
	if text == "" || !strings.Contains(text, "grpc://spec-a:443") {
		t.Fatalf("ModelSpec.String() = %q", text)
	}

	raw, path := spec.Descriptor()
	assertRawDescriptor(t, raw, path, []int{1, 2})

	sm = spec.ProtoReflect()
	tokenFD := sm.Descriptor().Fields().ByName("tokenRateLimit")
	if tokenFD == nil {
		t.Fatal("tokenRateLimit field descriptor not found")
	}
	if !tokenFD.HasPresence() || !tokenFD.HasOptionalKeyword() || !sm.Has(tokenFD) {
		t.Fatal("tokenRateLimit should be present and proto3 optional")
	}
	if tokenFD.ContainingOneof() == nil || !tokenFD.ContainingOneof().IsSynthetic() {
		t.Fatal("tokenRateLimit should belong to a synthetic oneof")
	}
	if got := sm.Get(tokenFD).String(); got != "" {
		t.Fatalf("reflected tokenRateLimit = %q, want empty", got)
	}

	routingFD := sm.Descriptor().Fields().ByName("routingMethod")
	if routingFD == nil || !routingFD.HasPresence() || !sm.Has(routingFD) {
		t.Fatal("routingMethod should be present and optional")
	}
	if got := sm.Get(routingFD).String(); got != routingMethod {
		t.Fatalf("reflected routingMethod = %q, want %q", got, routingMethod)
	}

	var decoded AuthLlmInvokeResponse_ModelSpec
	roundTripMessage(t, &spec, &decoded)
	if !reflect.DeepEqual(decoded.GetUris(), spec.Uris) {
		t.Fatalf("decoded uris = %v, want %v", decoded.GetUris(), spec.Uris)
	}
	if decoded.TokenRateLimit == nil || *decoded.TokenRateLimit != "" {
		t.Fatalf("decoded token rate limit pointer = %v", decoded.TokenRateLimit)
	}
	if decoded.RoutingMethod == nil || *decoded.RoutingMethod != routingMethod {
		t.Fatalf("decoded routing method pointer = %v", decoded.RoutingMethod)
	}

	spec.Reset()
	if !proto.Equal(&spec, &AuthLlmInvokeResponse_ModelSpec{}) {
		t.Fatalf("ModelSpec after Reset() = %v, want empty", &spec)
	}
	if spec.Uris != nil || spec.TokenRateLimit != nil || spec.RoutingMethod != nil {
		t.Fatal("ModelSpec fields were not cleared by Reset()")
	}
}

func TestAuthLlmWorkerMessages(t *testing.T) {
	var req AuthLlmWorkerRequest

	if got := req.ProtoReflect().Descriptor().FullName(); got != "llm_gateway.AuthLlmWorkerRequest" {
		t.Fatalf("AuthLlmWorkerRequest descriptor name = %q", got)
	}
	req.ProtoMessage()
	req.WorkerToken = "worker-token-abc"

	if got := req.GetWorkerToken(); got != "worker-token-abc" {
		t.Fatalf("GetWorkerToken() = %q", got)
	}
	if text := req.String(); text == "" || !strings.Contains(text, "worker-token-abc") {
		t.Fatalf("AuthLlmWorkerRequest.String() = %q", text)
	}
	raw, path := req.Descriptor()
	assertRawDescriptor(t, raw, path, []int{2})
	if got := req.ProtoReflect().Descriptor().FullName(); got != "llm_gateway.AuthLlmWorkerRequest" {
		t.Fatalf("second ProtoReflect() descriptor name = %q", got)
	}

	var decodedReq AuthLlmWorkerRequest
	roundTripMessage(t, &req, &decodedReq)
	if decodedReq.GetWorkerToken() != "worker-token-abc" {
		t.Fatalf("decoded worker token = %q", decodedReq.GetWorkerToken())
	}

	req.Reset()
	if !proto.Equal(&req, &AuthLlmWorkerRequest{}) {
		t.Fatalf("AuthLlmWorkerRequest after Reset() = %v", &req)
	}
	if req.GetWorkerToken() != "" {
		t.Fatal("worker token not cleared by Reset()")
	}

	var resp AuthLlmWorkerResponse

	if got := resp.ProtoReflect().Descriptor().FullName(); got != "llm_gateway.AuthLlmWorkerResponse" {
		t.Fatalf("AuthLlmWorkerResponse descriptor name = %q", got)
	}
	resp.ProtoMessage()
	resp.RoutingKey = "worker-route-7"

	if got := resp.GetRoutingKey(); got != "worker-route-7" {
		t.Fatalf("GetRoutingKey() = %q", got)
	}
	if text := resp.String(); text == "" || !strings.Contains(text, "worker-route-7") {
		t.Fatalf("AuthLlmWorkerResponse.String() = %q", text)
	}
	raw, path = resp.Descriptor()
	assertRawDescriptor(t, raw, path, []int{3})
	if got := resp.ProtoReflect().Descriptor().FullName(); got != "llm_gateway.AuthLlmWorkerResponse" {
		t.Fatalf("second ProtoReflect() descriptor name = %q", got)
	}

	var decodedResp AuthLlmWorkerResponse
	roundTripMessage(t, &resp, &decodedResp)
	if decodedResp.GetRoutingKey() != "worker-route-7" {
		t.Fatalf("decoded routing key = %q", decodedResp.GetRoutingKey())
	}

	resp.Reset()
	if !proto.Equal(&resp, &AuthLlmWorkerResponse{}) {
		t.Fatalf("AuthLlmWorkerResponse after Reset() = %v", &resp)
	}
	if resp.GetRoutingKey() != "" {
		t.Fatal("routing key not cleared by Reset()")
	}
}

func TestLlmGatewayFileDescriptorAndSchema(t *testing.T) {
	fd := File_llm_gateway_proto
	if fd == nil {
		t.Fatal("File_llm_gateway_proto is nil")
	}
	if got := fd.Path(); got != "llm_gateway.proto" {
		t.Fatalf("file path = %q", got)
	}
	if got := fd.Package(); got != "llm_gateway" {
		t.Fatalf("file package = %q", got)
	}
	if got := fd.Messages().Len(); got != 4 {
		t.Fatalf("top-level message count = %d, want 4", got)
	}
	if got := fd.Services().Len(); got != 1 {
		t.Fatalf("service count = %d, want 1", got)
	}

	if fd.Messages().ByName("AuthLlmInvokeRequest") == nil {
		t.Fatal("AuthLlmInvokeRequest descriptor missing")
	}
	if fd.Messages().ByName("AuthLlmWorkerRequest") == nil {
		t.Fatal("AuthLlmWorkerRequest descriptor missing")
	}
	if fd.Messages().ByName("AuthLlmWorkerResponse") == nil {
		t.Fatal("AuthLlmWorkerResponse descriptor missing")
	}

	service := fd.Services().ByName("LlmGateway")
	if service == nil {
		t.Fatal("LlmGateway service descriptor missing")
	}
	if got := service.FullName(); got != "llm_gateway.LlmGateway" {
		t.Fatalf("service full name = %q", got)
	}
	if got := service.Methods().Len(); got != 2 {
		t.Fatalf("LlmGateway method count = %d, want 2", got)
	}

	invoke := service.Methods().ByName("AuthLlmInvocation")
	if invoke == nil {
		t.Fatal("AuthLlmInvocation method descriptor missing")
	}
	if got := invoke.Input().FullName(); got != "llm_gateway.AuthLlmInvokeRequest" {
		t.Fatalf("AuthLlmInvocation input = %q", got)
	}
	if got := invoke.Output().FullName(); got != "llm_gateway.AuthLlmInvokeResponse" {
		t.Fatalf("AuthLlmInvocation output = %q", got)
	}

	worker := service.Methods().ByName("AuthLlmWorker")
	if worker == nil {
		t.Fatal("AuthLlmWorker method descriptor missing")
	}
	if got := worker.Input().FullName(); got != "llm_gateway.AuthLlmWorkerRequest" {
		t.Fatalf("AuthLlmWorker input = %q", got)
	}
	if got := worker.Output().FullName(); got != "llm_gateway.AuthLlmWorkerResponse" {
		t.Fatalf("AuthLlmWorker output = %q", got)
	}

	respDesc := fd.Messages().ByName("AuthLlmInvokeResponse")
	if respDesc == nil {
		t.Fatal("AuthLlmInvokeResponse descriptor missing")
	}
	if got := respDesc.FullName(); got != "llm_gateway.AuthLlmInvokeResponse" {
		t.Fatalf("AuthLlmInvokeResponse full name = %q", got)
	}
	if got := respDesc.Fields().Len(); got != 7 {
		t.Fatalf("AuthLlmInvokeResponse field count = %d, want 7", got)
	}
	if got := respDesc.Messages().Len(); got != 3 {
		t.Fatalf("AuthLlmInvokeResponse nested message count = %d, want 3", got)
	}
	if got := respDesc.Oneofs().Len(); got != 3 {
		t.Fatalf("AuthLlmInvokeResponse oneof count = %d, want 3 synthetic oneofs", got)
	}
	for i := 0; i < respDesc.Oneofs().Len(); i++ {
		if !respDesc.Oneofs().Get(i).IsSynthetic() {
			t.Fatalf("AuthLlmInvokeResponse oneof %d is not synthetic", i)
		}
	}

	authContext := respDesc.Fields().ByName("authContext")
	if authContext == nil || !authContext.IsMap() {
		t.Fatal("authContext map descriptor missing")
	}
	if authContext.MapKey().Kind() != protoreflect.StringKind ||
		authContext.MapValue().Kind() != protoreflect.StringKind {
		t.Fatalf("authContext kinds = %v/%v", authContext.MapKey().Kind(), authContext.MapValue().Kind())
	}

	modelSpecs := respDesc.Fields().ByName("modelSpecs")
	if modelSpecs == nil || !modelSpecs.IsMap() {
		t.Fatal("modelSpecs map descriptor missing")
	}
	if modelSpecs.MapKey().Kind() != protoreflect.StringKind ||
		modelSpecs.MapValue().Kind() != protoreflect.MessageKind {
		t.Fatalf("modelSpecs kinds = %v/%v", modelSpecs.MapKey().Kind(), modelSpecs.MapValue().Kind())
	}
	if got := modelSpecs.MapValue().Message().FullName(); got != "llm_gateway.AuthLlmInvokeResponse.ModelSpec" {
		t.Fatalf("modelSpecs value full name = %q", got)
	}

	modelSpecDesc := respDesc.Messages().ByName("ModelSpec")
	if modelSpecDesc == nil {
		t.Fatal("ModelSpec descriptor missing")
	}
	if got := modelSpecDesc.FullName(); got != "llm_gateway.AuthLlmInvokeResponse.ModelSpec" {
		t.Fatalf("ModelSpec full name = %q", got)
	}
	if got := modelSpecDesc.Fields().Len(); got != 3 {
		t.Fatalf("ModelSpec field count = %d, want 3", got)
	}
	if got := modelSpecDesc.Oneofs().Len(); got != 2 {
		t.Fatalf("ModelSpec oneof count = %d, want 2 synthetic oneofs", got)
	}
	for i := 0; i < modelSpecDesc.Oneofs().Len(); i++ {
		if !modelSpecDesc.Oneofs().Get(i).IsSynthetic() {
			t.Fatalf("ModelSpec oneof %d is not synthetic", i)
		}
	}

	tokenRateLimit := modelSpecDesc.Fields().ByName("tokenRateLimit")
	if tokenRateLimit == nil || !tokenRateLimit.HasPresence() || !tokenRateLimit.HasOptionalKeyword() {
		t.Fatal("tokenRateLimit should be a proto3 optional field")
	}
	routingMethod := modelSpecDesc.Fields().ByName("routingMethod")
	if routingMethod == nil || !routingMethod.HasPresence() || !routingMethod.HasOptionalKeyword() {
		t.Fatal("routingMethod should be a proto3 optional field")
	}
	uris := modelSpecDesc.Fields().ByName("uris")
	if uris == nil || !uris.IsList() || uris.Kind() != protoreflect.StringKind {
		t.Fatal("uris should be a repeated string field")
	}
}
