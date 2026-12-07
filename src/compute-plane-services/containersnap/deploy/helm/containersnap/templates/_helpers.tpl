{{- /*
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
*/ -}}
{{/*
Common helpers for the containersnap chart.
*/}}

{{- define "containersnap.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "containersnap.fullname" -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "containersnap.labels" -}}
app.kubernetes.io/name: {{ include "containersnap.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "containersnap.selectorLabels" -}}
app.kubernetes.io/name: {{ include "containersnap.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "containersnap.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{ printf "%s:%s" .Values.image.repository $tag }}
{{- end -}}

{{- /*
  The watchdog container's image. Must be a different image from
  `containersnap.image` to avoid the snapshotter-switch first-install race
  kubelet pre-pulls the installer image under
  the OLD snapshotter for the init container, the install swaps the
  default snapshotter, and the watchdog then fails to extract under the
  NEW snapshotter because containerd's content store has no uncompressed-
  tar for that digest. Using a different (and tiny) image avoids the
  whole race because the watchdog image is pulled fresh under the new
  snapshotter, not re-extracted.
*/}}
{{- define "containersnap.watchdogImage" -}}
{{ printf "%s:%s" .Values.image.watchdog.repository .Values.image.watchdog.tag }}
{{- end -}}
