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

package config

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/pflag"
	"github.com/spf13/viper"
)

// FileEnvSuffix ends the name of an environment variable that holds the path
// of a file to read a setting from. NAME_FILE names the file for setting NAME.
const FileEnvSuffix = "_FILE"

// maxSettingFileSize is the largest setting file ApplyFileEnvs reads.
const maxSettingFileSize = 1 << 20

var envKeyReplacer = strings.NewReplacer("-", "_", ".", "_")

// ApplyFileEnvs sets flag settings from files. For a flag whose environment
// variable is NAME, a set NAME_FILE names a file whose content becomes the
// setting, as if NAME held it. Credentials passed this way stay out of the
// process environment, where any process allowed to read it, and every child
// process, would see them.
//
// Call it after binding the flags to the environment, with no environment
// prefix, and before unmarshalling. One trailing "\n" or "\r\n" is removed
// from the content; a bare trailing "\r" is kept. It is an error when NAME is
// also set in the environment or on the command line, or when the file cannot
// be read or is larger than 1 MiB: a process must not start without a
// credential it was given. Errors name the variable and the path, never the
// content.
func ApplyFileEnvs(v *viper.Viper, flags *pflag.FlagSet) error {
	var errs []error
	flags.VisitAll(func(f *pflag.Flag) {
		env := strings.ToUpper(envKeyReplacer.Replace(f.Name))
		fileEnv := env + FileEnvSuffix
		path, ok := os.LookupEnv(fileEnv)
		if !ok {
			return
		}
		if _, direct := os.LookupEnv(env); direct || f.Changed {
			errs = append(errs, fmt.Errorf("%s and %s are both set; set only one", env, fileEnv))
			return
		}
		value, err := readSettingFile(path)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", fileEnv, err))
			return
		}
		v.Set(f.Name, value)
	})
	return errors.Join(errs...)
}

func readSettingFile(path string) (string, error) {
	if path == "" {
		return "", errors.New("empty file path")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open setting file: %w", err)
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxSettingFileSize+1))
	if err != nil {
		return "", fmt.Errorf("read setting file %s: %w", path, err)
	}
	if len(data) > maxSettingFileSize {
		return "", fmt.Errorf("setting file %s is larger than %d bytes", path, maxSettingFileSize)
	}
	value := string(data)
	if v, ok := strings.CutSuffix(value, "\r\n"); ok {
		return v, nil
	}
	return strings.TrimSuffix(value, "\n"), nil
}
