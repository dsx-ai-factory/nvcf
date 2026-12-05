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

package nvca

import (
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"

	mscontroller "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/miniservice"
	nvcaconfig "github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/types/nvca/config"
)

func TestUtilsHAModeFrom(t *testing.T) {
	log := logrus.New()
	for in, want := range map[string]string{
		"":           mscontroller.UtilsHAModeNone,
		"none":       mscontroller.UtilsHAModeNone,
		"preferred":  mscontroller.UtilsHAModePreferred,
		" Enforced ": mscontroller.UtilsHAModeEnforced,
		"true":       mscontroller.UtilsHAModeNone,
		"required":   mscontroller.UtilsHAModeNone,
	} {
		assert.Equal(t, want, utilsHAModeFrom(log, nvcaconfig.WorkloadConfig{UtilsHAMode: in}), "value %q", in)
	}
}
