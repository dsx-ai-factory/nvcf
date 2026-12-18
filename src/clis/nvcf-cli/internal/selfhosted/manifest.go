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

package selfhosted

import (
	"context"
	"fmt"
	"net/http"
	"net/netip"
	"regexp"
	"strings"
	"time"
)

type ManifestStatus uint8

const (
	Unreachable ManifestStatus = iota
	Present
	Missing
	Denied
)

// ImageReference is a parsed image reference.
type ImageReference struct {
	Host       string // registry API host
	Repository string
	Reference  string // tag or digest
}

// ParseImage splits an image reference the way container runtimes do.
func ParseImage(image string) (ImageReference, error) {
	name, ref := image, "latest"
	if i := strings.Index(name, "@"); i >= 0 {
		name, ref = image[:i], image[i+1:]
		if j := strings.LastIndex(name, ":"); j > strings.LastIndex(name, "/") {
			name = name[:j]
		}
	} else if j := strings.LastIndex(name, ":"); j > strings.LastIndex(name, "/") {
		name, ref = image[:j], image[j+1:]
	}
	host, repo := "docker.io", name
	if i := strings.Index(name, "/"); i >= 0 {
		first := name[:i]
		if strings.ContainsAny(first, ".:") || first == "localhost" {
			host, repo = first, name[i+1:]
		}
	}
	if !validRegistryHost(host) || !validRepo.MatchString(repo) || !validRef.MatchString(ref) {
		return ImageReference{}, fmt.Errorf("invalid image reference")
	}
	r := ImageReference{Host: host, Repository: repo, Reference: ref}
	if host == "docker.io" || host == "index.docker.io" {
		r.Host = "registry-1.docker.io"
		if !strings.Contains(repo, "/") {
			r.Repository = "library/" + repo
		}
	}
	return r, nil
}

func validRegistryHost(host string) bool {
	if !strings.HasPrefix(host, "[") {
		return validRegistry.MatchString(host)
	}
	if strings.HasSuffix(host, "]") {
		addr, err := netip.ParseAddr(host[1 : len(host)-1])
		return err == nil && addr.Is6() && addr.Zone() == ""
	}
	endpoint, err := netip.ParseAddrPort(host)
	return err == nil && endpoint.Addr().Is6() && endpoint.Addr().Zone() == ""
}

const manifestAccept = "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, " +
	"application/vnd.docker.distribution.manifest.v2+json, application/vnd.oci.image.manifest.v1+json"

var (
	validRegistry = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9.-]*(:[0-9]+)?$")
	validRepo     = regexp.MustCompile("^[a-z0-9]+([._/-]+[a-z0-9]+)*$")
	validRef      = regexp.MustCompile("^([a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}|sha256:[0-9a-f]{64})$")
)

// ProbeManifest asks the configured registry for an image without downloading layers.
func ProbeManifest(ctx context.Context, image string) (ManifestStatus, string) {
	return probeManifest(ctx, newRegistryHTTPClient(30*time.Second), image)
}
func probeManifest(ctx context.Context, client *http.Client, image string) (ManifestStatus, string) {
	ref, err := ParseImage(image)
	if err != nil {
		return Unreachable, "invalid image reference"
	}
	endpoint := fmt.Sprintf("https://%s/v2/%s/manifests/%s", ref.Host, ref.Repository, ref.Reference)
	head := func(auth string) (*http.Response, error) {
		return doRegistryRequest(ctx, client, func() (*http.Request, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodHead, endpoint, nil)
			if err != nil {
				return nil, err
			}
			req.Header.Set("Accept", manifestAccept)
			if auth != "" {
				req.Header.Set("Authorization", auth)
			}
			return req, nil
		})
	}
	res, err := head("")
	if err != nil {
		return Unreachable, "manifest request failed"
	}
	_ = res.Body.Close()
	if res.StatusCode == http.StatusUnauthorized {
		challenge := selectAuthChallenge(res.Header.Values("WWW-Authenticate"))
		creds := registryCredentialsFrom(ctx)
		login := creds.lookupChallenged(ctx, ref.Host, ref.Repository, challenge)
		var cred *registryCredential
		if login.ok {
			cred = &login.cred
		}
		var auth string
		if strings.EqualFold(authChallengeScheme(challenge), "basic") {
			if cred == nil {
				return Denied, "registry login required"
			}
			req := &http.Request{Header: http.Header{}}
			req.SetBasicAuth(cred.user, cred.pass)
			auth = req.Header.Get("Authorization")
		} else {
			token, err := exchangeBearerToken(ctx, client, ref.Host, ref.Repository, challenge, cred)
			if err != nil {
				return Unreachable, "registry authentication failed"
			}
			auth = "Bearer " + token
		}
		res, err = head(auth)
		if err != nil {
			return Unreachable, "authenticated manifest request failed"
		}
		_ = res.Body.Close()
	}
	switch res.StatusCode {
	case http.StatusOK:
		return Present, ""
	case http.StatusNotFound:
		return Missing, "manifest not found"
	case http.StatusUnauthorized, http.StatusForbidden:
		return Denied, "registry access denied"
	default:
		return Unreachable, fmt.Sprintf("registry returned HTTP %d", res.StatusCode)
	}
}
