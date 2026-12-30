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

package preflightrules

// Locations names the product objects the checks read. Defaults match
// Self-Managed 1.0.10 to 1.1.9; a rules file overrides a field in its
// `locations` block when a release renames something.
type Locations struct {
	Cassandra struct {
		Namespace   string `yaml:"namespace"`
		Selector    string `yaml:"selector"`
		Container   string `yaml:"container"`
		StatefulSet string `yaml:"statefulset"`
		AdminUser   string `yaml:"admin_user"`
	} `yaml:"cassandra"`
	OpenBao struct {
		Namespace   string `yaml:"namespace"`
		Selector    string `yaml:"selector"`
		Container   string `yaml:"container"`
		StatefulSet string `yaml:"statefulset"`
		Address     string `yaml:"address"`
	} `yaml:"openbao"`
	NATS struct {
		Namespace   string `yaml:"namespace"`
		Container   string `yaml:"container"`
		MonitorPort int    `yaml:"monitor_port"`
	} `yaml:"nats"`
	Receipt struct {
		Namespace string `yaml:"namespace"`
		ConfigMap string `yaml:"configmap"`
		Key       string `yaml:"key"`
	} `yaml:"receipt"`
	ComputePlane struct {
		Namespace   string `yaml:"namespace"`
		IdentityMap string `yaml:"identity_configmap"`
		IdentityKey string `yaml:"identity_key"`
		ChartPrefix string `yaml:"operator_chart_prefix"`
	} `yaml:"compute_plane"`
}

// DefaultLocations returns the defaults.
func DefaultLocations() Locations {
	var l Locations
	l.Cassandra.Namespace, l.Cassandra.Selector = "cassandra-system", "app.kubernetes.io/name=cassandra"
	l.Cassandra.Container, l.Cassandra.StatefulSet, l.Cassandra.AdminUser = "cassandra", "cassandra", "cassandra"
	l.OpenBao.Namespace, l.OpenBao.Selector = "vault-system", "app.kubernetes.io/name=openbao,component=server"
	l.OpenBao.Container, l.OpenBao.StatefulSet, l.OpenBao.Address = "openbao", "openbao-server", "http://127.0.0.1:8200"
	l.NATS.Namespace, l.NATS.Container, l.NATS.MonitorPort = "nats-system", "nats", 8222
	l.Receipt.Namespace, l.Receipt.ConfigMap, l.Receipt.Key = "nvcf", "nvcf-upgrade-receipt", "installed_stack_version"
	l.ComputePlane.Namespace, l.ComputePlane.IdentityMap, l.ComputePlane.IdentityKey = "nvca-operator", "nvcfbackend-self-managed", "cluster-dto.yaml"
	l.ComputePlane.ChartPrefix = "helm-nvca-operator-"
	return l
}
