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

package cmd

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	advisor "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/upgradeadvisor/embedded"
	"github.com/spf13/cobra"
)

const (
	planInvalidInput = 6
	planNoPath       = 7
)

func newUpgradePlan() *cobra.Command {
	var request advisor.Request
	var directory string
	cmd := &cobra.Command{
		Use:               "plan",
		Short:             "Plan an upgrade offline without changing the installation",
		Long:              "Use the catalog in this CLI or a corrected local directory. No cluster, token or configuration is required. Checks remain pending. Use --output text, json or markdown.",
		Example:           "  nvcf-cli self-hosted upgrade plan --from 1.0.4 --to 1.1.1 --output json",
		Args:              cobra.NoArgs,
		SilenceUsage:      true,
		PersistentPreRunE: func(*cobra.Command, []string) error { return nil },
		RunE: func(cmd *cobra.Command, _ []string) error {
			if strings.TrimSpace(request.From) == "" || strings.TrimSpace(request.To) == "" {
				return fmt.Errorf("--from and --to are required")
			}
			if cmd.Flags().Changed("catalog") && directory == "" {
				return fmt.Errorf("--catalog requires a directory")
			}
			format := selfHostedOutput
			if selfHostedJSON {
				if cmd.Flags().Changed("output") && format != "json" {
					return fmt.Errorf("--json conflicts with --output %s", format)
				}
				format = "json"
			}
			if format != "text" && format != "json" && format != "markdown" {
				return fmt.Errorf("--output must be text, json or markdown")
			}
			catalog, err := loadPlanCatalog(directory)
			if err != nil {
				return err
			}
			result := advisor.Plan(catalog, request)
			result.CatalogOverride = directory != ""
			if err := printPlan(cmd.OutOrStdout(), format, result); err != nil {
				return fmt.Errorf("write upgrade plan: %w", err)
			}
			// Planning outcomes are complete results, even on nonzero exits.
			var code int
			switch result.Status {
			case advisor.InvalidInput:
				code = planInvalidInput
			case advisor.NoPath:
				code = planNoPath
			default:
				return nil
			}
			cmd.SilenceErrors = true
			return &ExitCodeError{Code: code, Msg: result.Message}
		},
	}
	cmd.Flags().StringVar(&request.From, "from", "", "Source NVCF release (required)")
	cmd.Flags().StringVar(&request.To, "to", "", "Target NVCF release (required)")
	cmd.Flags().StringVar(&directory, "catalog", "", "Read a corrected catalog and its release and edition manifests from this local root directory")
	return cmd
}

func loadPlanCatalog(directory string) (*advisor.Catalog, error) {
	if directory == "" {
		return advisor.Load(embedded.Files)
	}
	// DirFS alone follows symlinks outside the supplied catalog.
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, fmt.Errorf("open --catalog: %w", err)
	}
	defer root.Close()
	c, err := advisor.Load(root.FS())
	if err != nil {
		return nil, fmt.Errorf("load --catalog: %w", err)
	}
	return c, nil
}

func printPlan(w io.Writer, format string, r advisor.Result) error {
	switch format {
	case "json":
		return json.NewEncoder(w).Encode(r)
	case "markdown":
		_, err := io.WriteString(w, advisor.Markdown(r))
		return err
	default:
		_, err := io.WriteString(w, advisor.Text(r))
		return err
	}
}
