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

package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"reflect"
	"time"

	"github.com/go-viper/mapstructure/v2"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/config"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/logs"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/shutdown"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/nvkit/tracing"
	sharedTypes "github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/types"
	"github.com/dsx-ai-factory/nvcf/src/libraries/go/worker/utils"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/worker-task/configs"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/worker-task/internal/types"
	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/worker-task/internal/worker"
)

// ------------------------------------------------------------------------

const (
	withHttpServer    = true
	withoutHttpServer = false
)

var workerEnvAliases = map[string][]string{
	"TASK_ID":     {"NVCT_TASK_ID"},
	"TASK_NAME":   {"NVCT_TASK_NAME"},
	"NCA_ID":      {"NVCT_NCA_ID"},
	"INSTANCE_ID": {"NVCT_INSTANCE_ID"},
}

// ------------------------------------------------------------------------

// isFatalRunError reports whether a terminal error from the root command is a
// genuine failure rather than the expected response to a shutdown signal.
func isFatalRunError(err error) bool {
	return err != nil && !shutdown.IsSignalError(err) && !errors.Is(err, types.ErrWorkerTerminatedUngracefully)
}

// Run is the entrypoint for the NVCT worker service.
func Run() {
	startupTime := time.Now().UTC()
	logger := utils.NewProductionLogger()
	defer logger.Close()
	defer tracing.Shutdown()

	rootCmd := NewRootCommand(context.Background(), logger, startupTime)
	err := rootCmd.Execute()
	if errors.Is(err, types.ErrWorkerTerminatedUngracefully) {
		utils.ExitReason(err)
		return
	}
	if isFatalRunError(err) {
		utils.ExitReason(err)
		zap.S().Panic(err)
	}
}

// ------------------------------------------------------------------------

func NewRootCommand(ctx context.Context, logger *logs.ZapLogger, startupTime time.Time) *cobra.Command {
	var cfgFile string
	var workerConfig configs.Config
	var w *worker.NVCTWorker
	var terminationGracePeriod time.Duration

	rootCmd := &cobra.Command{
		Use:          "worker",
		Short:        "NVCT Worker Service",
		Long:         `NVIDIA Cloud Task Worker Container`,
		SilenceUsage: true,
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			v, err := config.InitConfig(cmd, cfgFile, "", "")
			if err != nil {
				return sharedTypes.NewInternalError(err)
			}
			if err := bindWorkerConfigEnvs(v, cmd.Flags()); err != nil {
				return sharedTypes.NewInternalError(err)
			}

			v.SetDefault("NVCT_RESULT_HANDLING_STRATEGY", "NONE")

			err = v.Unmarshal(&workerConfig, viperDecoderConfig())
			if err != nil {
				return sharedTypes.NewInternalError(err)
			}

			terminationGracePeriod, err = utils.ConvertISO8601Duration(workerConfig.TerminationGracePeriod)
			if err != nil {
				zap.L().Warn("failed to calculate termination grace period, defaulting to no grace period", zap.Error(err))
			}

			w, err = worker.NewNVCTWorker(ctx, logger, workerConfig)
			if err != nil {
				return err
			}

			return w.Setup(withHttpServer)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, cancel := context.WithCancelCause(ctx)
			defer func() {
				if ctx.Err() == nil {
					cancel(nil)
				}
			}()

			// Wait for shutdown signals and terminate the worker gracefully
			signalChan := make(chan os.Signal, 1)
			signal.Notify(signalChan, shutdown.Signals()...)
			defer signal.Stop(signalChan)
			go func() {
				select {
				case sig := <-signalChan:
					if err := w.PreStopCheck(ctx); err == nil {
						zap.L().Info("Pre stop check passed, wait for graceful termination")
						workerTerminationPeriod := min(20*terminationGracePeriod/100, configs.MaxTerminationPeriod)
						// Wait for wrapping up ongoing uploads and sending final task results
						// before cancel child goroutines and terminate.
						if waitDuration := terminationGracePeriod - workerTerminationPeriod; waitDuration > 0 {
							timer := time.NewTimer(waitDuration)
							select {
							case <-timer.C:
							case <-ctx.Done():
								timer.Stop()
							}
						}
					} else {
						zap.L().Error("Pre stop check failed, terminating", zap.Error(err))
					}
					cancel(shutdown.NewSignalError(sig))
				case <-ctx.Done():
				}
			}()

			if err := w.Run(ctx, withHttpServer); err != nil {
				if cause := context.Cause(ctx); shutdown.IsSignalError(cause) {
					if errors.Is(err, types.ErrWorkerTerminatedUngracefully) {
						utils.ExitReason(err)
					}
					return cause
				}
				return err
			}
			return nil
		},
	}

	rootCmd.PersistentFlags().StringVar(&cfgFile, "config", "", "config file (default: $HOME/"+config.DefaultConfigPath+"/config.yaml)")

	configType := reflect.TypeOf(configs.Config{})
	for i := 0; i < configType.NumField(); i++ {
		field := configType.Field(i)
		envName := field.Tag.Get("mapstructure")
		rootCmd.Flags().String(envName, "", "")
	}

	return rootCmd
}

func bindWorkerConfigEnvs(v *viper.Viper, flags *pflag.FlagSet) error {
	var bindErr error
	flags.VisitAll(func(flag *pflag.Flag) {
		if bindErr != nil {
			return
		}

		envNames := append([]string{flag.Name}, workerEnvAliases[flag.Name]...)
		bindArgs := append([]string{flag.Name}, envNames...)
		bindErr = v.BindEnv(bindArgs...)
	})
	return bindErr
}

func viperDecoderConfig() viper.DecoderConfigOption {
	return func(dc *mapstructure.DecoderConfig) {
		dc.DecodeHook = mapstructure.ComposeDecodeHookFunc(
			stringToResultStrategyHookFunc(),
			utils.StringToDurationHookFunc(),
		)
	}
}

func stringToResultStrategyHookFunc() mapstructure.DecodeHookFunc {
	resultHandlingStrategyMapping := map[string]types.ResultHandlingStrategy{
		"UPLOAD": types.UPLOAD_STRATEGY,
		"NONE":   types.NO_STRATEGY,
	}
	return func(f reflect.Type, t reflect.Type, data interface{}) (interface{}, error) {
		if f.Kind() == reflect.String && t == reflect.TypeOf(types.ResultHandlingStrategy(0)) {
			strategyStr := data.(string)
			if strategy, ok := resultHandlingStrategyMapping[strategyStr]; ok {
				return strategy, nil
			}
			return types.UNKNOWN_STRATEGY, fmt.Errorf("invalid result handling strategy: %s", strategyStr)
		}
		return data, nil
	}
}
