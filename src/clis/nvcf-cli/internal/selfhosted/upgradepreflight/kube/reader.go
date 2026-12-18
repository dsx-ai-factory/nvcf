/*
SPDX-FileCopyrightText: Copyright (c) NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package kube restricts cluster access to the reads used by upgrade checks.
package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes/scheme"
	typed "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/remotecommand"
)

// Reader deliberately exposes neither a clientset nor arbitrary commands or URLs.
type Reader interface {
	Read(ctx context.Context, dest any, resource, namespace, name, selector string) error
	Members(Pod) ([]byte, error)
	Snapshots(Pod) ([]byte, error)
	Ledger(Pod, string, string, []byte) ([]byte, error)
	Bao(Pod, string) ([]byte, error)
	Streams(Pod, int) ([]byte, error)
}

type Pod struct {
	Context                    context.Context
	Namespace, Name, Container string
}

type client struct {
	cfg   *rest.Config
	api   rest.Interface
	err   error
	debug func(string, ...any)
}

var safeName = regexp.MustCompile("^[A-Za-z0-9_.:@-]{1,128}$")

func displayName(s string) string {
	if s == "" {
		return "default"
	}
	if !safeName.MatchString(s) || strings.Contains(strings.ToLower(s), "nvapi-") {
		return "[hidden]"
	}
	return s
}

// Neither server response bodies nor kubeconfig parser errors are safe for reports.
func readFailure(err error) string {
	var dns *net.DNSError
	var network *net.OpError
	switch {
	case errors.Is(err, os.ErrNotExist), apierrors.IsNotFound(err):
		return "not found"
	case errors.Is(err, os.ErrPermission), apierrors.IsForbidden(err):
		return "permission denied"
	case apierrors.IsUnauthorized(err):
		return "authentication failed"
	case apierrors.IsTimeout(err), errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case apierrors.IsServiceUnavailable(err):
		return "service unavailable"
	case apierrors.IsTooManyRequests(err):
		return "API rate limit exceeded"
	case errors.As(err, &dns):
		return "DNS lookup failed"
	case errors.As(err, &network):
		return "connection failed"
	case strings.Contains(err.Error(), "x509:"):
		return "certificate verification failed"
	default:
		return "check configuration and access"
	}
}

// New binds an explicit file to its context. An invalid file never redirects
// a check to the in-cluster service account or another cluster.
func New(file, name string, debug func(string, ...any)) Reader {
	c := &client{debug: debug}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if file != "" {
		rules.ExplicitPath = file
	}
	source := "default"
	if file != "" {
		source = displayName(filepath.Base(file))
	}
	raw, err := rules.Load()
	if err != nil {
		c.err = fmt.Errorf("cannot load kubeconfig %s: %s", source, readFailure(err))
		return c
	}
	c.cfg, err = clientcmd.NewNonInteractiveClientConfig(*raw, name, &clientcmd.ConfigOverrides{}, rules).ClientConfig()
	if err != nil {
		c.err = fmt.Errorf("cannot resolve kubeconfig context %s in %s: %s", displayName(name), source, readFailure(err))
		return c
	}
	c.cfg.Timeout = 2 * time.Minute
	api, err := typed.NewForConfig(c.cfg)
	if err != nil {
		c.err = fmt.Errorf("cannot initialize Kubernetes client for context %s: %s", displayName(name), readFailure(err))
		return c
	}
	c.api = api.RESTClient()
	return c
}

func (c *client) trace(format string, a ...any) {
	if c.debug != nil {
		c.debug(format, a...)
	}
}

const metadataOnly = "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1"

func (c *client) Read(ctx context.Context, dest any, resource, ns, name, selector string) error {
	if c.err != nil {
		return c.err
	}
	base := "/api/v1"
	switch resource {
	case "pods", "nodes", "persistentvolumeclaims", "configmaps", "secrets":
	case "statefulsets", "deployments", "daemonsets":
		base = "/apis/apps/v1"
	case "storageclasses":
		base = "/apis/storage.k8s.io/v1"
	case "nvcfbackends":
		base = "/apis/nvcf.nvidia.io/v1"
	default:
		return errors.New("unsupported resource")
	}
	if resource == "secrets" && (selector != "owner=helm" || name != "") {
		return errors.New("only Helm metadata can be listed")
	}
	if ns != "" && len(validation.IsDNS1123Label(ns)) != 0 || name != "" && len(validation.IsDNS1123Subdomain(name)) != 0 {
		return errors.New("invalid object location")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	q := c.api.Get().AbsPath(base).SetHeader("Accept", "application/json")
	if ns != "" {
		q.Namespace(ns)
	}
	q.Resource(resource)
	if name != "" {
		q.Name(name)
	}
	if selector != "" {
		q.Param("labelSelector", selector)
	}
	if resource == "secrets" || resource == "configmaps" && name == "" {
		q.SetHeader("Accept", metadataOnly)
	}
	c.trace("GET %s/%s/%s", ns, resource, name)
	data, err := q.DoRaw(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("cannot read %s: %s", filepath.Join(ns, resource, name), readFailure(err))
	}
	if err = json.Unmarshal(data, dest); err != nil {
		return fmt.Errorf("invalid %s response", resource)
	}
	return nil
}

func (c *client) Streams(p Pod, port int) ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	if port < 1 || port > 65535 {
		return nil, errors.New("invalid NATS monitor port")
	}
	ctx, cancel := context.WithTimeout(p.Context, 2*time.Minute)
	defer cancel()
	c.trace("GET %s/%s/proxy/jsz", p.Namespace, p.Name)
	data, err := c.api.Get().SetHeader("Accept", "application/json").Namespace(p.Namespace).Resource("pods").Name(fmt.Sprintf("%s:%d", p.Name, port)).SubResource("proxy").Suffix("jsz").Param("accounts", "true").Param("streams", "true").Param("config", "true").DoRaw(ctx)
	if err != nil {
		return nil, fmt.Errorf("cannot read pods/proxy for %s/%s: %s", p.Namespace, p.Name, readFailure(err))
	}
	return data, nil
}

func (c *client) Members(p Pod) ([]byte, error)   { return c.exec(p, nil, "nodetool", "status") }
func (c *client) Snapshots(p Pod) ([]byte, error) { return c.exec(p, nil, "nodetool", "listsnapshots") }
func (c *client) Bao(p Pod, addr string) ([]byte, error) {
	return c.exec(p, nil, "bao", "status", "-format=json", "-address="+addr)
}

var identifier = regexp.MustCompile("^[a-z][a-z0-9_]*$")

const readLedger = `umask 077
d=$(mktemp -d); trap 'rm -rf "$d"' EXIT
IFS= read -r p
printf '[auth_provider]\nmodule = cassandra.auth\nclassname = PlainTextAuthProvider\n' > "$d/cqlshrc"
printf '[PlainTextAuthProvider]\nusername = %s\npassword = %s\n' "$2" "$p" > "$d/credentials"
cqlsh --cqlshrc="$d/cqlshrc" --credentials="$d/credentials" --no-color -e "$1"`

func (c *client) Ledger(p Pod, table, user string, password []byte) ([]byte, error) {
	if !identifier.MatchString(user) || len(password) == 0 || bytes.ContainsAny(password, "\r\n\x00") {
		return nil, errors.New("invalid Cassandra login input")
	}
	query := "SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'schema_migrations';"
	if table != "" {
		if !identifier.MatchString(table) {
			return nil, errors.New("invalid migration table name")
		}
		query = "SELECT version, dirty FROM schema_migrations." + table + ";"
	}
	input := append(bytes.Clone(password), '\n')
	defer clear(input)
	return c.exec(p, input, "sh", "-ec", readLedger, "sh", query, user)
}

var loginRejected = regexp.MustCompile("(?i)bad credentials|AuthenticationFailed")

func (c *client) exec(p Pod, input []byte, command ...string) ([]byte, error) {
	if c.err != nil {
		return nil, c.err
	}
	ctx, cancel := context.WithTimeout(p.Context, 2*time.Minute)
	defer cancel()
	c.trace("read %s/%s via pods/exec", p.Namespace, p.Name)
	req := c.api.Post().Namespace(p.Namespace).Resource("pods").Name(p.Name).SubResource("exec").
		VersionedParams(&core.PodExecOptions{Container: p.Container, Command: command, Stdin: input != nil, Stdout: true, Stderr: true}, scheme.ParameterCodec)
	ex, err := remotecommand.NewSPDYExecutor(c.cfg, http.MethodPost, req.URL())
	if err != nil {
		return nil, errors.New("cannot initialize pods/exec")
	}
	var out, diag bytes.Buffer
	opts := remotecommand.StreamOptions{Stdout: &out, Stderr: &diag}
	if input != nil {
		opts.Stdin = bytes.NewReader(input)
	}
	if err := ex.StreamWithContext(ctx, opts); err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if loginRejected.Match(diag.Bytes()) {
			return nil, errors.New("AuthenticationFailed")
		}
		var status interface{ ExitStatus() int }
		if command[0] == "bao" && errors.As(err, &status) && status.ExitStatus() == 2 {
			return out.Bytes(), nil
		}
		if errors.As(err, &status) {
			return nil, fmt.Errorf("pods/exec on %s/%s (%s) exited with code %d", p.Namespace, p.Name, p.Container, status.ExitStatus())
		}
		return nil, fmt.Errorf("pods/exec read failed for %s/%s (%s): %s", p.Namespace, p.Name, p.Container, readFailure(err))
	}
	return out.Bytes(), nil
}

// Object is the part of a Kubernetes object the checks read.
type Object struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name              string            `json:"name"`
		Namespace         string            `json:"namespace"`
		Generation        int64             `json:"generation"`
		Labels            map[string]string `json:"labels"`
		DeletionTimestamp *string           `json:"deletionTimestamp"`
	} `json:"metadata"`
	Spec   json.RawMessage   `json:"spec"`
	Status json.RawMessage   `json:"status"`
	Data   map[string]string `json:"data"`
}

// List is a Kubernetes list.
type List struct {
	Items []Object `json:"items"`
}

// Condition is a status condition.
type Condition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
}

// ConditionTrue reports whether a condition of the type is True.
func ConditionTrue(conds []Condition, t string) bool {
	for _, c := range conds {
		if c.Type == t && c.Status == "True" {
			return true
		}
	}
	return false
}
