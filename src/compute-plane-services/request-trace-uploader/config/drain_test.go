// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"strings"
	"testing"
	"time"
)

func TestDrainQuietDefaultsAndValidValues(t *testing.T) {
	tests := map[string]struct {
		env  map[string]string
		want time.Duration
	}{
		"default with the default drain":    {env: nil, want: 10 * time.Second},
		"default kept under a longer drain": {env: map[string]string{EnvDrainTimeout: "5m"}, want: 10 * time.Second},
		"default halved for a short drain":  {env: map[string]string{EnvDrainTimeout: "4s"}, want: 2 * time.Second},
		"default off with no drain":         {env: map[string]string{EnvDrainTimeout: "0s"}, want: 0},
		"set below the drain":               {env: map[string]string{EnvDrainTimeout: "15s", EnvDrainQuiet: " 5s "}, want: 5 * time.Second},
		"set to zero turns it off":          {env: map[string]string{EnvDrainQuiet: "0s"}, want: 0},
		"zero with no drain":                {env: map[string]string{EnvDrainTimeout: "0s", EnvDrainQuiet: "0s"}, want: 0},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg, err := LoadStrict(mapLookup(requiredEnv(tc.env)), nil)
			if err != nil {
				t.Fatalf("LoadStrict() error = %v", err)
			}
			if cfg.DrainQuiet != tc.want {
				t.Fatalf("DrainQuiet = %v, want %v", cfg.DrainQuiet, tc.want)
			}
		})
	}
}

func TestDrainQuietRejectsBadValues(t *testing.T) {
	tests := map[string]map[string]string{
		"without a unit":        {EnvDrainQuiet: "10"},
		"negative":              {EnvDrainQuiet: "-1s"},
		"not a duration":        {EnvDrainQuiet: "soon"},
		"equal to the drain":    {EnvDrainQuiet: "60s"},
		"longer than the drain": {EnvDrainTimeout: "15s", EnvDrainQuiet: "20s"},
		"set with no drain":     {EnvDrainTimeout: "0s", EnvDrainQuiet: "1s"},
	}
	for name, env := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := LoadStrict(mapLookup(requiredEnv(env)), nil)
			if err == nil {
				t.Fatal("LoadStrict() error = nil, want the bad value refused")
			}
			if !strings.Contains(err.Error(), EnvDrainQuiet) {
				t.Fatalf("error = %v, want it to name %s", err, EnvDrainQuiet)
			}
			if value := env[EnvDrainQuiet]; strings.TrimSpace(value) != "" && strings.Contains(err.Error(), value) {
				t.Fatalf("error = %v, want the value left out", err)
			}
		})
	}
}

func TestDrainMinWaitDefaultsAndValidValues(t *testing.T) {
	tests := map[string]struct {
		env  map[string]string
		want time.Duration
	}{
		"default off":                     {env: nil, want: 0},
		"frontend stop time":              {env: map[string]string{EnvDrainMinWait: " 35s "}, want: 35 * time.Second},
		"fills the drain with the window": {env: map[string]string{EnvDrainTimeout: "45s", EnvDrainMinWait: "35s"}, want: 35 * time.Second},
		"set to zero":                     {env: map[string]string{EnvDrainMinWait: "0s"}, want: 0},
		"zero with no drain":              {env: map[string]string{EnvDrainTimeout: "0s", EnvDrainMinWait: "0s"}, want: 0},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			cfg, err := LoadStrict(mapLookup(requiredEnv(tc.env)), nil)
			if err != nil {
				t.Fatalf("LoadStrict() error = %v", err)
			}
			if cfg.DrainMinWait != tc.want {
				t.Fatalf("DrainMinWait = %v, want %v", cfg.DrainMinWait, tc.want)
			}
		})
	}
}

func TestDrainMinWaitRejectsBadValues(t *testing.T) {
	tests := map[string]map[string]string{
		"without a unit":                    {EnvDrainMinWait: "35"},
		"negative":                          {EnvDrainMinWait: "-1s"},
		"not a duration":                    {EnvDrainMinWait: "soon"},
		"leaves no room for the window":     {EnvDrainMinWait: "51s"},
		"past a short drain and its window": {EnvDrainTimeout: "15s", EnvDrainMinWait: "10s"},
		"with the quiet window off":         {EnvDrainQuiet: "0s", EnvDrainMinWait: "5s"},
		"set with no drain":                 {EnvDrainTimeout: "0s", EnvDrainMinWait: "1s"},
	}
	for name, env := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := LoadStrict(mapLookup(requiredEnv(env)), nil)
			if err == nil {
				t.Fatal("LoadStrict() error = nil, want the bad value refused")
			}
			if !strings.Contains(err.Error(), EnvDrainMinWait) {
				t.Fatalf("error = %v, want it to name %s", err, EnvDrainMinWait)
			}
			if value := strings.TrimSpace(env[EnvDrainMinWait]); value != "" && strings.Contains(err.Error(), value) {
				t.Fatalf("error = %v, want the value left out", err)
			}
		})
	}
}
