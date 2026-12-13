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
//   - file: a model card file's location: an http(s) URL is an addr; an
//     absolute filesystem path or an hf:// URL is copied as data.
//   - host: an addr that may also be a bare host, an address or a DNS
//     name with no port (the bootstrap host a decode worker reaches an
//     SGLang prefill worker at); the same host rule.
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
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvsnap/internal/webhook"
	corev1 "k8s.io/api/core/v1"
)

// leafKind is what a registration leaf holds (registrationSchema).
type leafKind int

const (
	leafData leafKind = iota
	leafAddr
	leafDynns
	// leafHost is an addr whose value may be the host alone, without a
	// port (an SGLang prefill worker's bootstrap host).
	leafHost
	// leafFile is a model card file's location (a CheckedFile's path):
	// an http(s) URL is an addr; an absolute filesystem path or an hf://
	// URL is data; anything else refuses.
	leafFile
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
// lib/llm/src/common/checked_file.rs:19): path, Either<PathBuf, Url>
// (checked_file.rs:20, written at :167-169), is a leafFile.
func checkedFile(prefix string) map[string]leafKind {
	return map[string]leafKind{prefix + "/path": leafFile, prefix + "/checksum": leafData, prefix + "/size": leafData}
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
		"runtime_config/disaggregated_endpoint/bootstrap_port",
	} {
		s[card+k] = leafData
	}
	// A prefill worker's DisaggregatedEndpoint (dynamo
	// lib/llm/src/local_model/runtime_config.rs:237, published by
	// lib/backend-common/src/worker.rs:2185): where a decode worker
	// bootstraps the KV transfer from.
	s[card+"runtime_config/disaggregated_endpoint/bootstrap_host"] = leafHost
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
	case leafHost:
		h, isString := v.(string)
		if !isString {
			return nil, fmt.Errorf("%s: a host that is not a string", at)
		}
		if _, err := netip.ParseAddr(h); err != nil && !dnsName(h) {
			// Not a bare host: host:port[/path], as an addr.
			moved, err := moveAddr(h, from, to)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", at, err)
			}
			return moved, nil
		}
		moved, err := moveOwnHost(h, from, to)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", at, err)
		}
		return moved, nil
	case leafFile:
		f, isString := v.(string)
		if !isString {
			return nil, fmt.Errorf("%s: a file location that is not a string", at)
		}
		moved, err := moveFile(f, from, to)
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
// brackets) or a DNS name, the port a number; no userinfo, query,
// fragment or white space anywhere. The path is the server's and is
// kept. Any other shape, or a host that is not from's, fails.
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
	if strings.ContainsAny(auth, "@?#") {
		return "", fmt.Errorf("address %q: not host:port", s)
	}
	if strings.ContainsAny(path, "?#") || strings.ContainsFunc(s, unicode.IsSpace) {
		// One endpoint and its path: no query, fragment or second address.
		return "", fmt.Errorf("address %q: more than [scheme://]host:port[/path]", s)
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

// moveFile returns f, a model card file's location, as the restored
// pod's. A worker that hosts its model files serves them at
// http://<its address>:<system port>/v1/metadata/... (dynamo
// lib/llm/src/local_model.rs:745-760, move_to_self_host): an http(s) URL
// is an addr. Without self-hosting it publishes the file's path on its
// disk, or hf://<repo>/<file> when the model is not on its disk
// (local_model.rs:705-727): neither is an address of the pod, and Dynamo
// reads them locally or from the hub, so they are copied. Any other shape
// refuses.
func moveFile(f string, from, to podIdentity) (string, error) {
	switch {
	case strings.HasPrefix(f, "http://") || strings.HasPrefix(f, "https://"):
		return moveAddr(f, from, to)
	case strings.HasPrefix(f, "hf://"), strings.HasPrefix(f, "/"):
		return f, nil
	}
	return "", fmt.Errorf("file location %q: neither an http(s) URL, an hf:// URL nor an absolute path", f)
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

// podIdentity is what names a pod in a registration: its addresses, and
// the names Kubernetes gives it (as kubelet writes them into its
// /etc/hosts: <hostname>, and <hostname>.<subdomain>.<namespace>.svc.<domain>
// under a headless service; and its pod DNS name,
// <address with dashes>.<namespace>.pod.<domain>), with the node it runs
// on. The names follow the pod across a restore, as its addresses do.
type podIdentity struct {
	IPs                                  []string
	Hostname, Subdomain, Namespace, Node string
}

// podIdentityOf is pod's podIdentity.
func podIdentityOf(pod *corev1.Pod) podIdentity {
	h := pod.Spec.Hostname
	if h == "" {
		h = pod.Name
	}
	return podIdentity{IPs: podIPsOf(pod), Hostname: h, Subdomain: pod.Spec.Subdomain, Namespace: pod.Namespace, Node: pod.Spec.NodeName}
}

// ownName reports whether name is one of the pod's own names: its
// hostname; <hostname>.<subdomain>, with its namespace and anything after
// .svc; or its pod DNS name in its namespace. DNS names compare without
// case. None without a hostname.
func (id podIdentity) ownName(name string) bool {
	_, ok := id.nameKind(name)
	return ok
}

// nameKind is ownName, with the kind of name it is: 'h' a hostname name,
// 'p' a pod DNS name.
func (id podIdentity) nameKind(name string) (byte, bool) {
	if id.Hostname == "" {
		return 0, false
	}
	l := strings.Split(strings.TrimSuffix(name, "."), ".")
	// The hostname whole: a pod name used as its hostname may hold dots.
	hl := strings.Split(id.Hostname, ".")
	if len(l) >= len(hl) && slices.EqualFunc(l[:len(hl)], hl, strings.EqualFold) {
		r := l[len(hl):]
		switch {
		case len(r) == 0:
			return 'h', true
		case id.Subdomain == "" || !strings.EqualFold(r[0], id.Subdomain):
			return 0, false
		case len(r) == 1:
			return 'h', true
		case !strings.EqualFold(r[1], id.Namespace):
			return 0, false
		case len(r) == 2 || strings.EqualFold(r[2], "svc"):
			return 'h', true
		}
		return 0, false
	}
	if a, pod := podDNSAddr(name); pod && strings.EqualFold(l[1], id.Namespace) && slices.Contains(parseAddrs(id.IPs), a) {
		return 'p', true
	}
	return 0, false
}

// moveName returns n, one of from's own names (ownName), as to's matching
// name: the hostname, its subdomain and namespace, or the pod DNS name's
// address and namespace. ok is false when n is none of from's names, or
// to has no match for it (no subdomain, no address of the family).
func moveName(n string, from, to podIdentity) (string, bool) {
	if from.Hostname == "" || to.Hostname == "" {
		return "", false
	}
	kind, ok := from.nameKind(n)
	if !ok {
		return "", false
	}
	l := strings.Split(n, ".")
	switch kind {
	case 'h':
		r := l[len(strings.Split(from.Hostname, ".")):]
		if len(r) > 0 && r[0] != "" {
			if to.Subdomain == "" {
				return "", false
			}
			r[0] = to.Subdomain
		}
		if len(r) > 1 && r[1] != "" {
			r[1] = to.Namespace
		}
		l = append([]string{to.Hostname}, r...)
	case 'p':
		a, _ := podDNSAddr(n)
		dst, ok := sameFamily(to, a)
		if !ok {
			return "", false
		}
		l[0], l[1] = dashedAddr(dst), to.Namespace
	}
	return strings.Join(l, "."), true
}

// podDNSAddr is the address a pod's DNS name spells
// (<address with dashes>.<namespace>.pod[.<domain>]: 10-0-0-5 for
// 10.0.0.5, fd00--5 for fd00::5), which resolves to that pod. pod is
// false for any other name.
func podDNSAddr(host string) (a netip.Addr, pod bool) {
	labels := strings.Split(strings.TrimSuffix(host, "."), ".")
	if len(labels) < 3 || !strings.EqualFold(labels[2], "pod") || !strings.Contains(labels[0], "-") {
		return netip.Addr{}, false
	}
	if a, err := netip.ParseAddr(strings.ReplaceAll(labels[0], "-", ".")); err == nil && a.Is4() {
		return a, true
	}
	if a, err := netip.ParseAddr(strings.ReplaceAll(labels[0], "-", ":")); err == nil && a.Is6() && a.Zone() == "" {
		return a.Unmap(), true
	}
	return netip.Addr{}, false
}

// sameFamily is id's first address of a's family.
func sameFamily(id podIdentity, a netip.Addr) (netip.Addr, bool) {
	for _, x := range parseAddrs(id.IPs) {
		if x.Is4() == a.Is4() {
			return x, true
		}
	}
	return netip.Addr{}, false
}

// dashedAddr is a as a pod DNS name's first label spells it.
func dashedAddr(a netip.Addr) string {
	return strings.NewReplacer(".", "-", ":", "-").Replace(a.String())
}

// parseAddrs returns the addresses of ips that parse, unmapped (an
// IPv4-mapped IPv6 address as its IPv4 address).
func parseAddrs(ips []string) []netip.Addr {
	var out []netip.Addr
	for _, s := range ips {
		if a, err := netip.ParseAddr(s); err == nil {
			out = append(out, a.Unmap())
		}
	}
	return out
}

// dnsName reports whether s is a DNS name as a resolver takes it: labels
// of 1 to 63 letters, digits and hyphens, of either case, neither starting
// nor ending with a hyphen, a label may start with a digit (RFC 1123), and
// a single trailing dot. It does not tell a name from an address:
// callers try the address first.
func dnsName(s string) bool {
	s = strings.TrimSuffix(s, ".")
	if s == "" || len(s) > 253 {
		return false
	}
	for _, l := range strings.Split(s, ".") {
		if len(l) == 0 || len(l) > 63 || l[0] == '-' || l[len(l)-1] == '-' {
			return false
		}
		for i := 0; i < len(l); i++ {
			c := l[i]
			if c != '-' && !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z') {
				return false
			}
		}
	}
	return true
}

// uriSchemeRe matches a URI scheme (RFC 3986).
var uriSchemeRe = regexp.MustCompile(`^[A-Za-z][-+.A-Za-z0-9]*$`)
