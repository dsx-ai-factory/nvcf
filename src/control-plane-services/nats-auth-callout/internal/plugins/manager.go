/*
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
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

package plugins

import (
	"context"
	"fmt"

	"go.uber.org/zap"

	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/config"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/nkey"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/oauth"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/types"
	"github.com/dsx-ai-factory/nvcf/src/control-plane-services/nats-auth-callout/internal/plugins/webhook"
)

// PluginKey represents a composite key for identifying plugins.
type PluginKey struct {
	AccountName string
	PluginName  string
}

// Manager manages authentication plugins.
type Manager struct {
	plugins map[PluginKey]types.AuthPlugin
	logger  *zap.Logger
	config  *config.ServiceConfig
}

// NewManager creates a new plugin manager.
func NewManager(config *config.ServiceConfig, logger *zap.Logger) *Manager {
	pm := &Manager{
		plugins: make(map[PluginKey]types.AuthPlugin),
		logger:  logger,
		config:  config,
	}
	pm.initializePlugins()
	return pm
}

// Authenticate attempts authentication using plugins for the specified account.
func (pm *Manager) Authenticate(ctx context.Context, request *types.Request) (*types.Result, error) {
	// Use plugin name from request
	pluginName := request.PluginName
	if pluginName == "" {
		return nil, types.NewAuthError(types.ErrTypeInvalidRequest, "plugin name not specified", 400)
	}

	// Create plugin key with account.
	pluginKey := PluginKey{
		AccountName: request.Account,
		PluginName:  pluginName,
	}
	plugin, exists := pm.plugins[pluginKey]
	if !exists {
		return nil, types.NewAuthError(types.ErrTypePluginError, fmt.Sprintf("plugin %s not found for account %s", pluginName, request.Account), 404)
	}

	// Authenticate using the specified plugin
	result, err := plugin.Authenticate(ctx, request)
	if err != nil {
		pm.logger.Error("Authentication failed",
			zap.String("account", request.Account),
			zap.String("plugin", pluginName),
			zap.Error(err),
		)
		return nil, err
	}

	pm.logger.Info("Authentication successful",
		zap.String("account", request.Account),
		zap.String("plugin", pluginName),
		zap.String("user_id", result.UserID),
	)

	return result, nil
}

// UnknownLabel replaces a plugin or account name that no configured plugin uses.
const UnknownLabel = "unknown"

// MetricLabels returns the plugin and account names to record as metric
// labels. A plugin name that no registered plugin uses, or an account that is
// not configured, becomes UnknownLabel, so names taken from a client's connect
// request cannot create new metric series.
func (pm *Manager) MetricLabels(plugin, account string) (string, string) {
	knownPlugin, knownAccount := false, false
	if pm != nil {
		for key := range pm.plugins {
			knownPlugin = knownPlugin || key.PluginName == plugin
			knownAccount = knownAccount || (key.AccountName != "" && key.AccountName == account)
		}
		if pm.config != nil && account != "" {
			_, configured := pm.config.AccountConfigs[account]
			knownAccount = knownAccount || configured
		}
	}
	if !knownPlugin {
		plugin = UnknownLabel
	}
	if !knownAccount {
		account = UnknownLabel
	}
	return plugin, account
}

// initializePlugins initializes all plugins based on current configuration.
func (pm *Manager) initializePlugins() {
	// Build plugin map
	pluginMap := make(map[PluginKey]types.AuthPlugin)

	// Count the accounts that enable each plugin configuration.
	accountsPerPlugin := make(map[string]int)
	for _, account := range pm.config.AccountConfigs {
		for _, plugin := range account.EnabledPlugins {
			accountsPerPlugin[plugin.ID]++
		}
	}

	// Collect all plugins from all accounts
	for accountName, account := range pm.config.AccountConfigs {
		for _, plugin := range account.EnabledPlugins {
			alias := plugin.Alias
			if alias == "" {
				alias = plugin.ID // Default to plugin ID if no alias
			}
			pluginAccountName := accountName
			if plugin.ID == "nkey" {
				// the nkey plugin maintains its own internal account list and is special cased.
				// we don't know the account name until the nkey is looked up by the plugin.
				pluginAccountName = ""
			}
			pluginKey := PluginKey{
				AccountName: pluginAccountName,
				PluginName:  alias,
			}

			// Find plugin config using plugin.ID as the key
			pluginConfig, pluginFound := pm.config.PluginConfigs[plugin.ID]
			if !pluginFound {
				pm.logger.Error("Plugin configuration not found",
					zap.String("account", accountName),
					zap.String("plugin", plugin.ID),
				)
				continue
			}

			// Create plugin instance
			pluginInstance, err := pm.createPlugin(pluginConfig.PluginType, pluginConfig.Config)
			if err != nil {
				pm.logger.Error("failed to create plugin",
					zap.String("account", accountName),
					zap.String("plugin", plugin.ID),
					zap.String("config_key", plugin.ID),
					zap.String("type", pluginConfig.PluginType),
					zap.Error(err),
				)
				continue
			}

			// A plugin that trusts the requested account must not be shared
			// across accounts unless it binds the account to the identity.
			if binder, ok := pluginInstance.(types.AccountBinder); ok && !binder.BindsAccount() && accountsPerPlugin[plugin.ID] > 1 {
				pm.logger.Error("plugin configuration shared across accounts without account binding; skipping",
					zap.String("account", accountName),
					zap.String("plugin", plugin.ID),
					zap.Int("accounts", accountsPerPlugin[plugin.ID]),
				)
				continue
			}

			pluginMap[pluginKey] = pluginInstance

			pm.logger.Info("Plugin created",
				zap.String("account", accountName),
				zap.String("plugin", plugin.ID),
				zap.String("alias", alias),
				zap.String("config_key", plugin.ID),
				zap.String("type", pluginConfig.PluginType),
			)
		}
	}

	// Store the plugin map
	pm.plugins = pluginMap
}

// createPlugin creates a new plugin instance based on type.
func (pm *Manager) createPlugin(pluginType string, config any) (types.AuthPlugin, error) {
	switch pluginType {
	case "oauth":
		return oauth.NewPlugin(config, pm.logger)
	case "webhook":
		return webhook.NewPlugin(config, pm.logger)
	case "nkey":
		return nkey.NewPlugin(config, pm.logger)
	default:
		return nil, fmt.Errorf("unknown plugin type: %s", pluginType)
	}
}
