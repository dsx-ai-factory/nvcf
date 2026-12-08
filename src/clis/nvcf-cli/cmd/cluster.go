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
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"nvcf-cli/internal/client"
	"nvcf-cli/internal/logging"

	"github.com/spf13/cobra"
)

// clusterCmd represents the cluster command group
var clusterCmd = &cobra.Command{
	Use:          "cluster",
	Short:        "Manage cluster resources",
	SilenceUsage: true,
	Long: `Manage and query cluster resources and GPU availability.

Available subcommands:
- list: List available cluster groups
- list-registered: List self-hosted cluster registrations`,
}

var clusterListCmd = &cobra.Command{
	Use:          "list",
	Short:        "List cluster groups",
	SilenceUsage: true,
	Long: `List available cluster groups and their GPU resources from ICMS.

The command calls ICMS GET /v1/si/accounts/{ncaId}/clusterGroups. It uses an
ICMS API key when one is saved or set in NVCF_ICMS_API_KEY, and otherwise the
admin token from "nvcf-cli init". A function API key is never sent to ICMS.

Examples:
  # List with the admin token
  nvcf-cli init
  nvcf-cli cluster list

  # List with an ICMS API key
  nvcf-cli api-key generate --for icms
  nvcf-cli cluster list`,
	RunE: runClusterList,
}

func init() {
	// Cluster commands
	rootCmd.AddCommand(clusterCmd)
	clusterCmd.AddCommand(clusterListCmd)
	clusterListCmd.Flags().String(clusterFlagNcaID, "nvcf-default", "NCA/tenant ID")
	addClusterICMSURLFlags(clusterListCmd)
	initClusterRegistrationCmds()
	initClusterAgentCmds()
}

// clusterListCredential picks the credential ICMS accepts for cluster-group
// listing: an ICMS-audience API key, then the admin token. A function API key
// is never used because ICMS rejects keys issued for another audience.
func clusterListCredential(config *client.Config) (bearer, source string, err error) {
	if config.ICMSAPIKey != "" {
		return config.ICMSAPIKey, "ICMS API key", nil
	}
	if config.Token != "" {
		return config.Token, "admin token", nil
	}
	return "", "", fmt.Errorf("no credential for ICMS cluster listing: run 'nvcf-cli api-key generate --for icms' or 'nvcf-cli init'")
}

func runClusterList(cmd *cobra.Command, args []string) error {
	ncaID, _ := cmd.Flags().GetString(clusterFlagNcaID)

	config, err := client.LoadConfigWithoutAuth()
	if err != nil {
		return fmt.Errorf(errFailedToLoadConfig, err)
	}
	bearer, source, err := clusterListCredential(config)
	if err != nil {
		return err
	}
	// An ICMS key alone sets no NVCF credential, and the client needs an auth
	// type. The request carries its own credential either way.
	if config.AuthType == "" {
		config.AuthType = client.AuthTypeBearer
	}

	c, err := client.NewClient(config)
	if err != nil {
		return fmt.Errorf(errFailedToCreateClient, err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), config.DefaultTimeout)
	defer cancel()

	icmsURL := getICMSURL(cmd, config)
	if config.Debug {
		logging.Debug("Listing cluster groups from %s for account %s using the %s", icmsURL, ncaID, source)
	}
	result, err := c.ListClusterGroups(ctx, icmsURL, ncaID, bearer)
	if err != nil {
		return fmt.Errorf("failed to list cluster groups with the %s: %w", source, err)
	}

	if jsonOutput {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
	}

	out := cmd.OutOrStdout()
	if len(result.ClusterGroups) == 0 {
		fmt.Fprintln(out, "No cluster groups found.")
		return nil
	}

	fmt.Fprintf(out, "Found %d cluster groups:\n\n", len(result.ClusterGroups))
	for _, group := range result.ClusterGroups {
		fmt.Fprintf(out, "ID: %s\n", group.ID)
		if group.Name != "" {
			fmt.Fprintf(out, "Name: %s\n", group.Name)
		}
		if group.NCAID != "" {
			fmt.Fprintf(out, "NCA ID: %s\n", group.NCAID)
		}
		if len(group.GPUs) > 0 {
			names := make([]string, 0, len(group.GPUs))
			for _, gpu := range group.GPUs {
				names = append(names, gpu.Name)
			}
			fmt.Fprintf(out, "Available GPUs: %s\n", strings.Join(names, ", "))
		}
		if len(group.Clusters) > 0 {
			fmt.Fprintf(out, "Clusters: %d\n", len(group.Clusters))
		}
		fmt.Fprintln(out, "---")
	}

	return nil
}
