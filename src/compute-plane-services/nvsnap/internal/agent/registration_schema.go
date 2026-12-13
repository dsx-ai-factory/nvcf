// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agent

// The schema of a Dynamo worker's Kubernetes registration
// (DynamoWorkerMetadata spec), the one source of truth for what a restore
// may publish of it.
//
// Every restore (in the capture's namespace, into another, and the
// namespace restore) moves a captured registration to its restored pod
// leaf by leaf, by the leaf's kind in registrationSchema:
//
//   - addr: where a peer connects. Parsed strictly as
//     [scheme://]host:port[/path]; the host must be one of the captured
//     pod's own addresses or names (podIdentity), and is rewritten to the
//     restored pod's. Anything else refuses the restore.
//   - dynns: the Dynamo namespace. Copied unchanged; a value that holds the
//     captured pod's Kubernetes namespace refuses a restore into another
//     namespace: the restored process answers under it there. Capture
//     keeps such a pod only for the identity restore
//     (identityBlocksCapture), which restores into the capture's namespace
//     alone (identityBeforeRestore), where the value still holds.
//   - data: names, numbers, checksums, flags. Copied unchanged, never read.
//
// A leaf the schema does not list refuses the restore with
// REGISTRATION_SCHEMA_UNKNOWN naming it: it could hold the captured pod's
// address. A capture keeps such a registration but records it as not
// restorable (rankRegistrations.Unrestorable). The schema lists the
// leaves Dynamo writes (dynamo lib/runtime/src/discovery/metadata.rs:38,
// mod.rs:714 DiscoveryInstance, and lib/llm/src/model_card.rs:977
// ModelDeploymentCard as a worker serializes it), as seen in the 75
// captured registrations of testdata/kube_discovery_corpus.json. When
// Dynamo adds a field, cross-namespace and in-place restores of that build
// start cold until the field is listed here.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sort"
	"strconv"
	"strings"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
)

// leafKind is what a registration leaf holds (registrationSchema).
type leafKind int

const (
	leafData leafKind = iota
	leafAddr
	leafDynns
)

// errRegistrationSchemaUnknown refuses a restore whose registration has a
// leaf registrationSchema does not list.
var errRegistrationSchemaUnknown = errors.New("REGISTRATION_SCHEMA_UNKNOWN")

// registrationMaps are the maps of a DynamoWorkerMetadata spec's data,
// each keyed by the path of the instance it holds (dynamo
// lib/runtime/src/discovery/metadata.rs:38 DiscoveryMetadata). A key names
// the Dynamo namespace (leafDynns); in a schema path it is "*".
var registrationMaps = map[string]bool{"endpoints": true, "model_cards": true, "event_channels": true, "event_sources": true}

// checkedFile lists the leaves of a CheckedFile at prefix (dynamo
// lib/llm/src/common/checked_file.rs:19): path, a URL a frontend fetches
// the file from, on the worker's system port, is an addr.
func checkedFile(prefix string) map[string]leafKind {
	return map[string]leafKind{prefix + "/path": leafAddr, prefix + "/checksum": leafData, prefix + "/size": leafData}
}

// instanceLeaves lists the leaves of a component::Instance at prefix
// (dynamo lib/runtime/src/component.rs:111).
func instanceLeaves(prefix string) map[string]leafKind {
	return map[string]leafKind{
		prefix + "/component": leafData, prefix + "/endpoint": leafData, prefix + "/namespace": leafDynns,
		prefix + "/instance_id": leafData, prefix + "/device_type": leafData, prefix + "/request_plane_codec": leafData,
		// TransportType::Tcp(address), the request plane address
		// (dynamo lib/runtime/src/component.rs:79). TransportType::Nats
		// (nats_tcp) names a NATS server, never the pod: not listed.
		prefix + "/transport/tcp": leafAddr,
	}
}

// registrationSchema is every leaf a restore may publish, by its path:
// keys from the spec's root joined by "/", a registration map's key as
// "*", an array's elements as "[]" after its key.
var registrationSchema = func() map[string]leafKind {
	s := map[string]leafKind{}
	add := func(m map[string]leafKind) {
		for k, v := range m {
			s[k] = v
		}
	}
	// DiscoveryInstance::Endpoint (dynamo lib/runtime/src/discovery/mod.rs:716).
	add(instanceLeaves("data/endpoints/*"))
	s["data/endpoints/*/type"] = leafData
	// DiscoveryInstance::EventChannel (mod.rs:730), its EventScope
	// (mod.rs:250) and EventTransport (mod.rs:148): Zmq's endpoint, where
	// subscribers connect, is an addr; Nats and ZmqBroker are not listed.
	add(map[string]leafKind{
		"data/event_channels/*/type": leafData, "data/event_channels/*/instance_id": leafData, "data/event_channels/*/topic": leafData,
		"data/event_channels/*/namespace": leafDynns, "data/event_channels/*/component": leafData,
		"data/event_channels/*/scope/kind": leafData, "data/event_channels/*/scope/endpoint/namespace": leafDynns,
		"data/event_channels/*/scope/endpoint/component": leafData, "data/event_channels/*/scope/endpoint/name": leafData,
		"data/event_channels/*/transport/kind":            leafData,
		"data/event_channels/*/transport/config/endpoint": leafAddr,
	})
	// DiscoveryInstance::EventSource (mod.rs:739): its metadata is the
	// publisher's own JSON; the KV router's, as captured.
	add(map[string]leafKind{
		"data/event_sources/*/type": leafData, "data/event_sources/*/topic": leafData, "data/event_sources/*/publisher_id": leafData,
		"data/event_sources/*/scope/kind": leafData, "data/event_sources/*/scope/endpoint/namespace": leafDynns,
		"data/event_sources/*/scope/endpoint/component": leafData, "data/event_sources/*/scope/endpoint/name": leafData,
		"data/event_sources/*/metadata/publisher_id":                leafData,
		"data/event_sources/*/metadata/kv_state_endpoint/namespace": leafDynns,
		"data/event_sources/*/metadata/kv_state_endpoint/component": leafData,
		"data/event_sources/*/metadata/kv_state_endpoint/name":      leafData,
		"data/event_sources/*/metadata/worker/dp_rank":              leafData,
		"data/event_sources/*/metadata/worker/worker_id":            leafData,
	})
	add(instanceLeaves("data/event_sources/*/metadata/recovery_target"))
	// DiscoveryInstance::Model (mod.rs:717) and its card_json, a
	// ModelDeploymentCard (dynamo lib/llm/src/model_card.rs:977).
	add(map[string]leafKind{
		"data/model_cards/*/type": leafData, "data/model_cards/*/namespace": leafDynns, "data/model_cards/*/component": leafData,
		"data/model_cards/*/endpoint": leafData, "data/model_cards/*/instance_id": leafData, "data/model_cards/*/model_suffix": leafData,
	})
	card := "data/model_cards/*/card_json/"
	for _, k := range []string{
		"display_name", "slug", "source_path", "worker_type", "context_length", "architectural_max_context_length",
		"kv_cache_block_size", "migration_limit", "model_type", "model_input", "media_decoder", "media_fetcher", "needs[][]",
		"runtime_config/context_length", "runtime_config/data_parallel_size", "runtime_config/data_parallel_start_rank",
		"runtime_config/enable_eagle", "runtime_config/enable_local_indexer", "runtime_config/exclude_tools_when_tool_choice_none",
		"runtime_config/kv_event_publishing_enabled", "runtime_config/max_num_batched_tokens", "runtime_config/max_num_seqs",
		"runtime_config/reasoning_parser", "runtime_config/tool_call_parser", "runtime_config/tool_call_arguments_format",
		"runtime_config/total_kv_blocks", "runtime_config/structural_tag_mode", "runtime_config/structural_tag_schema",
		"runtime_config/structural_tag_scope",
		"runtime_config/structural_tag/allow_tool_calls_with_structured_output", "runtime_config/structural_tag/reasoning_boundary",
		"runtime_config/structural_tag/schema", "runtime_config/structural_tag/scope", "runtime_config/structural_tag/tool_arguments_any_order",
		"runtime_config/runtime_data/lora_requires_registration", "runtime_config/runtime_data/stream_interval",
		"runtime_config/runtime_data/token_budget/combined_limit", "runtime_config/runtime_data/token_budget/reject_prompt_overflow",
		"runtime_config/runtime_data/token_budget/reject_total_overflow",
		"runtime_config/runtime_data/tool_call_structural_tag_excludes_reasoning",
		"runtime_config/runtime_data/vllm_enable_tower_connector_lora", "runtime_config/runtime_data/vllm_inference_v1_generate",
	} {
		s[card+k] = leafData
	}
	// The card's CheckedFiles (model_card.rs): model_info (382),
	// tokenizer (408-409), prompt_formatter and chat_template_file
	// (451-460, 999-1003), gen_config (507), extra_files (1118).
	add(checkedFile(card + "model_info/hf_config_json"))
	add(checkedFile(card + "tokenizer/hf_tokenizer_json"))
	add(checkedFile(card + "tokenizer/tiktoken_model"))
	add(checkedFile(card + "gen_config/hf_generation_config_json"))
	add(checkedFile(card + "extra_files[]"))
	for _, pf := range []string{"prompt_formatter", "chat_template_file"} {
		add(checkedFile(card + pf + "/hf_tokenizer_config_json"))
		for _, v := range []string{"hf_chat_template", "hf_chat_template_json"} {
			add(checkedFile(card + pf + "/" + v + "/file"))
			s[card+pf+"/"+v+"/is_custom"] = leafData
		}
	}
	return s
}()

// schemaPath is the schema path of the key k under path: a registration
// map's key is "*".
func schemaPath(path []string, k string) []string {
	if len(path) == 2 && path[0] == "data" && registrationMaps[path[1]] {
		k = "*"
	}
	return append(append([]string(nil), path...), k)
}

// moveRegistration returns spec (JSON) as the restored pod's (to), leaf by
// leaf by registrationSchema, from the captured pod's (from): addr leaves
// rewritten from from's host to to's, everything else copied. It fails
// when a leaf is not listed (errRegistrationSchemaUnknown), when an addr
// leaf does not name one of from's hosts or to has no match for it, and
// when a Dynamo namespace holds from's Kubernetes namespace and to is in
// another (checkDynns). A leaf the schema does not list is found before
// any other refusal, so its code is the one reported. Numbers are
// decoded exactly (instance IDs are integers of up to 64 bits) and
// returned as an unstructured object holds them.
func moveRegistration(spec json.RawMessage, from, to podIdentity) (map[string]any, error) {
	d := json.NewDecoder(bytes.NewReader(spec))
	d.UseNumber()
	var v map[string]any
	if err := d.Decode(&v); err != nil {
		return nil, fmt.Errorf("registration spec: %w", err)
	}
	if leaf := unknownLeaf(spec); leaf != "" {
		return nil, fmt.Errorf("%w: %s is not a registration field the restore knows (registrationSchema)", errRegistrationSchemaUnknown, leaf)
	}
	out, err := moveLeaves(v, nil, from, to)
	if err != nil {
		return nil, err
	}
	return out.(map[string]any), nil
}

// moveLeaves is moveRegistration below path. Maps are walked in key
// order, so the leaf a refusal names is always the same.
func moveLeaves(v any, path []string, from, to podIdentity) (any, error) {
	switch t := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			p := schemaPath(path, k)
			if p[len(p)-1] == "*" {
				// The instance's path: names the Dynamo namespace.
				if err := checkDynns(k, strings.Join(p, "/")+" (key)", from, to); err != nil {
					return nil, err
				}
			}
			e, err := moveLeaves(t[k], p, from, to)
			if err != nil {
				return nil, err
			}
			t[k] = e
		}
		return t, nil
	case []any:
		if len(path) == 0 {
			return nil, fmt.Errorf("%w: a registration spec that is a list", errRegistrationSchemaUnknown)
		}
		p := append(append([]string(nil), path[:len(path)-1]...), path[len(path)-1]+"[]")
		for i, e := range t {
			x, err := moveLeaves(e, p, from, to)
			if err != nil {
				return nil, err
			}
			t[i] = x
		}
		return t, nil
	}
	at := strings.Join(path, "/")
	kind, ok := registrationSchema[at]
	if !ok {
		return nil, fmt.Errorf("%w: %s is not a registration field the restore knows (registrationSchema)", errRegistrationSchemaUnknown, at)
	}
	switch kind {
	case leafAddr:
		s, isString := v.(string)
		if !isString {
			return nil, fmt.Errorf("%s: an address that is not a string", at)
		}
		moved, err := moveAddr(s, from, to)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", at, err)
		}
		return moved, nil
	case leafDynns:
		if s, isString := v.(string); isString {
			if err := checkDynns(s, at, from, to); err != nil {
				return nil, err
			}
		}
	}
	if n, isNumber := v.(json.Number); isNumber {
		// As an unstructured object holds numbers.
		if i, err := n.Int64(); err == nil {
			return i, nil
		}
		f, _ := n.Float64()
		return f, nil
	}
	return v, nil
}

// checkDynns refuses a Dynamo namespace s that holds the captured pod's
// Kubernetes namespace (webhook.NamesNamespace, the rule capture's
// ownInstanceBlocks applies to DYN_NAMESPACE) when the restore moves the
// pod to another namespace: the restored process answers under it, which
// the restored pod's frontend does not look under. In the capture's own
// namespace the value still holds, and is copied.
func checkDynns(s, at string, from, to podIdentity) error {
	if !strings.EqualFold(from.Namespace, to.Namespace) && webhook.NamesNamespace(s, from.Namespace) {
		return fmt.Errorf("%s: the Dynamo namespace %q names the captured pod's namespace %q", at, s, from.Namespace)
	}
	return nil
}

// moveAddr returns s, an addr leaf, with its host, one of from's own
// addresses or names, as to's. s is parsed strictly:
// [scheme://]host:port[/path], the host an address (an IPv6 one in
// brackets) or a DNS name, the port a number, and no userinfo, query or
// fragment before the path. The path is the server's and is kept. Any
// other shape, or a host that is not from's, fails.
func moveAddr(s string, from, to podIdentity) (string, error) {
	scheme, rest := "", s
	if i := strings.Index(s, "://"); i >= 0 {
		scheme, rest = s[:i+3], s[i+3:]
		if !uriSchemeRe.MatchString(s[:i]) {
			return "", fmt.Errorf("address %q: not a URL scheme", s)
		}
	}
	auth, path := rest, ""
	if j := strings.IndexByte(rest, '/'); j >= 0 {
		auth, path = rest[:j], rest[j:]
	}
	if strings.ContainsAny(auth, "@?# \t") {
		return "", fmt.Errorf("address %q: not host:port", s)
	}
	host, port, err := net.SplitHostPort(auth)
	if err != nil {
		return "", fmt.Errorf("address %q: %w", s, err)
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 || strconv.Itoa(n) != port {
		return "", fmt.Errorf("address %q: port %q", s, port)
	}
	moved, err := moveOwnHost(host, from, to)
	if err != nil {
		return "", fmt.Errorf("address %q: %w", s, err)
	}
	return scheme + net.JoinHostPort(moved, port) + path, nil
}

// moveOwnHost returns host, one of from's addresses or names, as to's: an
// address as to's of the same family (an IPv4-mapped one keeps its form),
// a name as to's matching name (moveName). Any other host fails.
func moveOwnHost(host string, from, to podIdentity) (string, error) {
	if a, err := netip.ParseAddr(host); err == nil {
		if a.Zone() != "" || !containsAddr(parseAddrs(from.IPs), a.Unmap()) {
			return "", fmt.Errorf("%s is not the captured pod's address %v", host, from.IPs)
		}
		dst, ok := sameFamily(to, a.Unmap())
		if !ok {
			return "", fmt.Errorf("the restored pod has no address of %s's family", host)
		}
		if a.Is4In6() {
			return netip.AddrFrom16(dst.As16()).String(), nil
		}
		return dst.String(), nil
	}
	if !dnsName(host) || !from.ownName(host) {
		return "", fmt.Errorf("%s is not one of the captured pod's addresses %v or names", host, from.IPs)
	}
	n, ok := moveName(host, from, to)
	if !ok {
		return "", fmt.Errorf("the restored pod has no name matching %s", host)
	}
	return n, nil
}

func containsAddr(l []netip.Addr, a netip.Addr) bool {
	for _, x := range l {
		if x == a {
			return true
		}
	}
	return false
}

// unknownLeaf is the first leaf of spec registrationSchema does not list,
// "" when there is none: what a capture records as not restorable.
func unknownLeaf(spec json.RawMessage) string {
	var v any
	if err := json.Unmarshal(spec, &v); err != nil {
		return "the spec does not parse"
	}
	var walk func(v any, path []string) string
	walk = func(v any, path []string) string {
		switch t := v.(type) {
		case map[string]any:
			keys := make([]string, 0, len(t))
			for k := range t {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				if u := walk(t[k], schemaPath(path, k)); u != "" {
					return u
				}
			}
			return ""
		case []any:
			if len(path) == 0 {
				return "the spec is a list"
			}
			p := append(append([]string(nil), path[:len(path)-1]...), path[len(path)-1]+"[]")
			for _, e := range t {
				if u := walk(e, p); u != "" {
					return u
				}
			}
			return ""
		}
		at := strings.Join(path, "/")
		if _, ok := registrationSchema[at]; !ok {
			return at
		}
		return ""
	}
	return walk(v, nil)
}
