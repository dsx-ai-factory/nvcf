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

package encryption

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"

	"github.com/dsx-ai-factory/nvcf/src/libraries/go/lib/pkg/core"
	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/kubeclients"
	nvcametrics "github.com/dsx-ai-factory/nvcf/src/compute-plane-services/nvca/internal/metrics"
)

const KEY_BYTES = 32

const (
	StorageClassBindMode    = "Immediate"
	StorageClassProvisioner = "nvmesh-csi.excelero.com"
	StorageClassVPG         = "vpg"
	StorageClassVPGType     = "DEFAULT_RAID_10_VPG"
	StorageClassFS          = "xfs"
	StorageClassCSIFS       = "csi.storage.k8s.io/fstype"
	StorageClassCSISecret   = "csi.storage.k8s.io/node-stage-secret-name"
	StorageClassCSINS       = "csi.storage.k8s.io/node-stage-secret-namespace"
)

func SetupEncryption(ctx context.Context, clients *kubeclients.KubeClients, ncaId, namespace string) (string, error) {
	logger := core.GetLogger(ctx)
	ncaHash := BuildMD5Hash(ncaId)
	scName := BuildStorageClassName(ncaHash)
	logger.WithFields(logrus.Fields{
		"nca_id":   ncaId,
		"nca_hash": ncaHash,
	}).Infof("Setting up NVMesh encryption")

	err := ensureNVMeshEncryptionSecret(ctx, clients, ncaHash, namespace)
	if err != nil {
		logger.WithFields(logrus.Fields{
			"nca_id": ncaId,
			"error":  err.Error(),
		}).Errorf("Unable to set up NVMesh encryption Secret")
		return "", err
	}

	err = ensureNVMeshEncryptionStorageClass(ctx, clients, ncaHash, namespace, scName)
	if err != nil {
		logger.WithFields(logrus.Fields{
			"nca_id": ncaId,
			"error":  err.Error(),
		}).Errorf("Unable to set up NVMesh encryption StorageClass")
		return "", err
	}

	return scName, nil
}

func ensureNVMeshEncryptionStorageClass(ctx context.Context, clients *kubeclients.KubeClients, secretName, namespace, scName string) error {
	logger := core.GetLogger(ctx)
	_, err := clients.K8s.StorageV1().StorageClasses().Get(ctx, scName, metav1.GetOptions{})

	// Track K8s API call metrics
	if metrics := nvcametrics.FromContext(ctx); metrics != nil {
		metrics.TrackK8sAPICall("storageclass", err)
	}

	if errors.IsNotFound(err) {
		logger.WithFields(logrus.Fields{
			"storageclass": scName,
			"namespace":    namespace,
		}).Debugf("Creating StorageClass")

		//create storage class
		allowedExpansion := true
		reclaimPolicy := corev1.PersistentVolumeReclaimRetain
		bindingMode := StorageClassBindMode

		scReq := &storagev1.StorageClass{
			ObjectMeta: metav1.ObjectMeta{
				Name: scName,
			},
			Provisioner:          StorageClassProvisioner,
			AllowVolumeExpansion: &allowedExpansion,
			VolumeBindingMode:    (*storagev1.VolumeBindingMode)(&bindingMode),
			ReclaimPolicy:        &reclaimPolicy,
			Parameters: map[string]string{
				StorageClassVPG:       StorageClassVPGType,
				StorageClassCSIFS:     StorageClassFS,
				StorageClassCSISecret: secretName,
				StorageClassCSINS:     namespace,
			},
		}
		_, err = clients.K8s.StorageV1().StorageClasses().Create(ctx, scReq, metav1.CreateOptions{})
	}
	return err
}

func ensureNVMeshEncryptionSecret(ctx context.Context, clients *kubeclients.KubeClients, name, namespace string) error {
	logger := core.GetLogger(ctx)
	_, err := clients.K8s.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})

	// Track K8s API call metrics
	if metrics := nvcametrics.FromContext(ctx); metrics != nil {
		metrics.TrackK8sAPICall("secret", err)
	}

	if errors.IsNotFound(err) {
		logger.WithFields(logrus.Fields{
			"nca_hash":  name,
			"namespace": namespace,
		}).Debugf("Creating secret")

		token, tokenErr := generateToken(rand.Reader)
		if tokenErr != nil {
			return tokenErr
		}
		secretRequest := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name: name,
			},
			Data: map[string][]byte{
				"dmcryptKey": []byte(token),
			},
		}
		_, err = clients.K8s.CoreV1().Secrets(namespace).Create(ctx, secretRequest, metav1.CreateOptions{})
	}
	return err
}

// generateToken returns a base64-encoded random key of KEY_BYTES bytes read
// from randReader. It fails instead of returning a weaker key when the
// reader cannot supply enough entropy.
func generateToken(randReader io.Reader) (string, error) {
	token := make([]byte, KEY_BYTES)
	if _, err := io.ReadFull(randReader, token); err != nil {
		return "", fmt.Errorf("generate encryption key: %w", err)
	}
	return base64.StdEncoding.EncodeToString(token), nil
}

func BuildMD5Hash(text string) string {
	hash := md5.Sum([]byte(text))
	return hex.EncodeToString(hash[:])
}

func BuildStorageClassName(text string) string {
	return text + "-sc"
}
