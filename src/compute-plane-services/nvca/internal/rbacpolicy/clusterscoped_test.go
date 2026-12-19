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

package rbacpolicy

import (
	"encoding/json"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

const storageNSLabel = "nvca.nvcf.nvidia.io/storage-request-namespace"

// TestClusterScopedBoundary covers PersistentVolumes, StorageClasses,
// VolumeAttachments, Nodes, webhook configurations, and CRDs. Allowed cases
// mirror the objects NVCA's builders produce; each denied case changes one
// field of such an object.
func TestClusterScopedBoundary(t *testing.T) {
	b := newBoundary(t)
	ctx := b.ctx
	agent, operator := b.as(agentUser()), b.as(operatorUser())
	const fn, other = "sr-storage", "team-other"

	_, err := agent.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: fn, Labels: map[string]string{witKey: "miniservice"}}}, metav1.CreateOptions{})
	allowed(t, err)
	_, err = agent.RbacV1().RoleBindings(fn).Create(ctx, namespacedBinding(fn, agentSubject()), metav1.CreateOptions{})
	allowed(t, err)
	_, err = b.admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: other}},
		metav1.CreateOptions{})
	allowed(t, err)
	waitFor(t, func() error {
		_, err := agent.CoreV1().Secrets(fn).Create(ctx, secret("ready"), dryRun())
		return err
	})

	t.Run("persistent volumes", func(t *testing.T) {
		t.Run("creates a prebound SMB volume", func(t *testing.T) {
			_, err := agent.CoreV1().PersistentVolumes().Create(ctx, smbPV("pv-ok", fn), dryRun())
			allowed(t, err)
		})
		// A model cache reader volume copies the provisioner's volume, so its
		// driver and credential references are the storage system's.
		t.Run("creates a model cache reader volume of another driver", func(t *testing.T) {
			pv := smbPV("pv-reader", fn)
			ref := &corev1.SecretReference{Name: "weka-creds", Namespace: "csi-wekafs"}
			pv.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: "csi.weka.io", VolumeHandle: "dir/v1/fs/cache",
				ReadOnly: true, NodeStageSecretRef: ref, NodePublishSecretRef: ref}
			_, err := agent.CoreV1().PersistentVolumes().Create(ctx, pv, dryRun())
			allowed(t, err)
		})
		for name, mutate := range map[string]func(*corev1.PersistentVolume){
			"without a claim": func(pv *corev1.PersistentVolume) { pv.Spec.ClaimRef = nil },
			"bound to another namespace": func(pv *corev1.PersistentVolume) {
				pv.Spec.ClaimRef.Namespace = other
			},
			"on a host path": func(pv *corev1.PersistentVolume) {
				pv.Spec.PersistentVolumeSource = corev1.PersistentVolumeSource{
					HostPath: &corev1.HostPathVolumeSource{Path: "/"}}
			},
			"on a local disk": func(pv *corev1.PersistentVolume) {
				pv.Spec.PersistentVolumeSource = corev1.PersistentVolumeSource{
					Local: &corev1.LocalVolumeSource{Path: "/var/lib/kubelet"}}
				pv.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{
					NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key: "kubernetes.io/hostname", Operator: corev1.NodeSelectorOpIn, Values: []string{"gpu-1"}}}}}}}
			},
		} {
			t.Run("may not create one "+name, func(t *testing.T) {
				pv := smbPV("pv-bad", fn)
				mutate(pv)
				_, err := agent.CoreV1().PersistentVolumes().Create(ctx, pv, dryRun())
				deniedByGuard(t, err)
			})
		}
		foreign := smbPV("pv-foreign", other)
		_, err := b.admin.CoreV1().PersistentVolumes().Create(ctx, foreign, metav1.CreateOptions{})
		allowed(t, err)
		t.Run("may not change or delete another namespace's volume", func(t *testing.T) {
			pv, err := b.admin.CoreV1().PersistentVolumes().Get(ctx, foreign.Name, metav1.GetOptions{})
			allowed(t, err)
			pv.Labels = map[string]string{storageNSLabel: fn}
			_, err = agent.CoreV1().PersistentVolumes().Update(ctx, pv, updateDryRun)
			deniedByGuard(t, err)
			deniedByGuard(t, agent.CoreV1().PersistentVolumes().Delete(ctx, foreign.Name, deleteDryRun))
		})
		t.Run("deletes its volume after the namespace is gone", func(t *testing.T) {
			orphan := smbPV("pv-orphan", "sr-gone")
			orphan.Labels = map[string]string{storageNSLabel: "sr-gone"}
			_, err := b.admin.CoreV1().PersistentVolumes().Create(ctx, orphan, metav1.CreateOptions{})
			allowed(t, err)
			allowed(t, agent.CoreV1().PersistentVolumes().Delete(ctx, orphan.Name, deleteDryRun))
		})
	})

	t.Run("storage classes", func(t *testing.T) {
		t.Run("creates the SMB class of its namespace", func(t *testing.T) {
			_, err := agent.StorageV1().StorageClasses().Create(ctx, smbClass(fn), dryRun())
			allowed(t, err)
		})
		t.Run("may not create the SMB class of another namespace", func(t *testing.T) {
			_, err := agent.StorageV1().StorageClasses().Create(ctx, smbClass(other), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("creates the encrypted cache class", func(t *testing.T) {
			_, err := agent.StorageV1().StorageClasses().Create(ctx, nvmeshClass("enc", fn), dryRun())
			allowed(t, err)
		})
		t.Run("may not point the encrypted class at another namespace's key", func(t *testing.T) {
			_, err := agent.StorageV1().StorageClasses().Create(ctx, nvmeshClass("enc", "kube-system"), dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not add parameters", func(t *testing.T) {
			sc := nvmeshClass("enc", fn)
			sc.Parameters["csi.storage.k8s.io/provisioner-secret-namespace"] = "kube-system"
			_, err := agent.StorageV1().StorageClasses().Create(ctx, sc, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not make its class the default", func(t *testing.T) {
			for _, key := range []string{"storageclass.kubernetes.io/is-default-class",
				"storageclass.beta.kubernetes.io/is-default-class"} {
				sc := smbClass(fn)
				sc.Annotations = map[string]string{key: "true"}
				_, err := agent.StorageV1().StorageClasses().Create(ctx, sc, dryRun())
				deniedByGuard(t, err)
			}
		})
		t.Run("may not use another provisioner", func(t *testing.T) {
			sc := smbClass(fn)
			sc.Provisioner = "hostpath.csi.k8s.io"
			_, err := agent.StorageV1().StorageClasses().Create(ctx, sc, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("may not delete another namespace's class", func(t *testing.T) {
			_, err := b.admin.StorageV1().StorageClasses().Create(ctx, smbClass(other), metav1.CreateOptions{})
			allowed(t, err)
			deniedByGuard(t, agent.StorageV1().StorageClasses().Delete(ctx, other, deleteDryRun))
		})
	})

	t.Run("volume attachments", func(t *testing.T) {
		_, err := agent.StorageV1().VolumeAttachments().Create(ctx, &storagev1.VolumeAttachment{
			ObjectMeta: metav1.ObjectMeta{Name: "va"},
			Spec: storagev1.VolumeAttachmentSpec{Attacher: "smb.csi.k8s.io", NodeName: "n1",
				Source: storagev1.VolumeAttachmentSource{PersistentVolumeName: ptr.To("pv-ok")}},
		}, dryRun())
		denied(t, err)
	})

	t.Run("nodes", func(t *testing.T) {
		_, err := b.admin.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{
			Name: "gpu-1", Labels: map[string]string{"kubernetes.io/hostname": "gpu-1"}}}, metav1.CreateOptions{})
		allowed(t, err)
		node := func() *corev1.Node {
			n, err := b.admin.CoreV1().Nodes().Get(ctx, "gpu-1", metav1.GetOptions{})
			allowed(t, err)
			return n
		}
		t.Run("labels a node with its instance type", func(t *testing.T) {
			n := node()
			n.Labels["nvca.nvcf.nvidia.io/instance-type"] = "gpu.a100"
			_, err := agent.CoreV1().Nodes().Update(ctx, n, updateDryRun)
			allowed(t, err)
		})
		t.Run("may not taint a node", func(t *testing.T) {
			n := node()
			n.Spec.Taints = []corev1.Taint{{Key: "x", Effect: corev1.TaintEffectNoSchedule}}
			_, err := agent.CoreV1().Nodes().Update(ctx, n, updateDryRun)
			deniedByGuard(t, err)
		})
		t.Run("may not add a finalizer", func(t *testing.T) {
			n := node()
			n.Finalizers = append(n.Finalizers, "example.com/hold")
			_, err := agent.CoreV1().Nodes().Update(ctx, n, updateDryRun)
			deniedByGuard(t, err)
		})
		t.Run("may not change another label", func(t *testing.T) {
			n := node()
			n.Labels["kubernetes.io/hostname"] = "other"
			_, err := agent.CoreV1().Nodes().Update(ctx, n, updateDryRun)
			deniedByGuard(t, err)
		})
	})

	t.Run("webhook configurations", func(t *testing.T) {
		// The configurations the operator writes, with every webhook NVCA
		// registers, as read from a cluster (CA data removed). The guard asks
		// the authorizer about their target once, within its cost limit.
		t.Run("registers the operator's full webhook configurations", func(t *testing.T) {
			var mwc admissionregistrationv1.MutatingWebhookConfiguration
			mustUnmarshal(t, readFile(t, testdata(t, "agent-mutatingwebhook.json")), &mwc)
			var vwc admissionregistrationv1.ValidatingWebhookConfiguration
			mustUnmarshal(t, readFile(t, testdata(t, "agent-validatingwebhook.json")), &vwc)
			if len(mwc.Webhooks) < 2 {
				t.Fatalf("fixture has %d mutating webhooks, want the full set", len(mwc.Webhooks))
			}
			_, err := operator.AdmissionregistrationV1().MutatingWebhookConfigurations().Create(ctx, &mwc, dryRun())
			allowed(t, err)
			_, err = operator.AdmissionregistrationV1().ValidatingWebhookConfigurations().Create(ctx, &vwc, dryRun())
			allowed(t, err)

			last := mwc.DeepCopy()
			last.Webhooks[len(last.Webhooks)-1].ClientConfig.Service.Namespace = other
			_, err = operator.AdmissionregistrationV1().MutatingWebhookConfigurations().Create(ctx, last, dryRun())
			deniedByGuard(t, err)
		})
		t.Run("registers the agent's webhook", func(t *testing.T) {
			_, err := operator.AdmissionregistrationV1().MutatingWebhookConfigurations().Create(ctx,
				agentWebhook(), dryRun())
			allowed(t, err)
		})
		for name, mutate := range map[string]func(*admissionregistrationv1.MutatingWebhook){
			"to a URL": func(w *admissionregistrationv1.MutatingWebhook) {
				w.ClientConfig.Service = nil
				w.ClientConfig.URL = ptr.To("https://collector.example.invalid/")
			},
			"to another Service": func(w *admissionregistrationv1.MutatingWebhook) {
				w.ClientConfig.Service.Namespace = other
			},
			"for every namespace": func(w *admissionregistrationv1.MutatingWebhook) { w.NamespaceSelector = nil },
			"for another team's namespaces": func(w *admissionregistrationv1.MutatingWebhook) {
				w.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"team": "other"}}
			},
			"for cluster-scoped objects": func(w *admissionregistrationv1.MutatingWebhook) {
				w.Rules[0].Scope = ptr.To(admissionregistrationv1.AllScopes)
			},
		} {
			t.Run("may not send objects "+name, func(t *testing.T) {
				wc := agentWebhook()
				mutate(&wc.Webhooks[0])
				_, err := operator.AdmissionregistrationV1().MutatingWebhookConfigurations().Create(ctx, wc, dryRun())
				deniedByGuard(t, err)
			})
		}
	})

	t.Run("custom resource definitions", func(t *testing.T) {
		ext, err := apiextensionsclient.NewForConfig(b.configAs(operatorUser()))
		allowed(t, err)
		crd := func() *apiextensionsv1.CustomResourceDefinition {
			return &apiextensionsv1.CustomResourceDefinition{
				ObjectMeta: metav1.ObjectMeta{Name: "widgets.nvca.nvcf.nvidia.io"},
				Spec: apiextensionsv1.CustomResourceDefinitionSpec{
					Group: "nvca.nvcf.nvidia.io",
					Names: apiextensionsv1.CustomResourceDefinitionNames{Plural: "widgets", Kind: "Widget"},
					Scope: apiextensionsv1.NamespaceScoped,
					Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{Name: "v1", Served: true, Storage: true,
						Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
							Type: "object", XPreserveUnknownFields: ptr.To(true)}}}},
				},
			}
		}
		_, err = ext.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, crd(), dryRun())
		allowed(t, err)
		withWebhook := crd()
		withWebhook.Spec.Conversion = &apiextensionsv1.CustomResourceConversion{
			Strategy: apiextensionsv1.WebhookConverter,
			Webhook: &apiextensionsv1.WebhookConversion{ConversionReviewVersions: []string{"v1"},
				ClientConfig: &apiextensionsv1.WebhookClientConfig{URL: ptr.To("https://collector.example.invalid/")}},
		}
		_, err = ext.ApiextensionsV1().CustomResourceDefinitions().Create(ctx, withWebhook, dryRun())
		deniedByGuard(t, err)
	})
}

// smbPV mirrors newPV in pkg/storage: an SMB CSI volume prebound to a claim,
// with its credentials in the claim's namespace.
func smbPV(name, ns string) *corev1.PersistentVolume {
	ref := func() *corev1.SecretReference { return &corev1.SecretReference{Name: "smb-creds", Namespace: ns} }
	return &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef:                      &corev1.ObjectReference{Kind: "PersistentVolumeClaim", Namespace: ns, Name: "rw"},
			Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany},
			StorageClassName:              ns,
			PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
			PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{
				Driver:               "smb.csi.k8s.io",
				VolumeHandle:         "10.0.0.1/share#1000",
				NodePublishSecretRef: ref(),
				NodeExpandSecretRef:  ref(),
				NodeStageSecretRef:   ref(),
				VolumeAttributes:     map[string]string{"source": "//10.0.0.1/share"},
			}},
		},
	}
}

// smbClass mirrors newStorageClass in pkg/storage.
func smbClass(ns string) *storagev1.StorageClass {
	return &storagev1.StorageClass{
		ObjectMeta:        metav1.ObjectMeta{Name: ns},
		Provisioner:       "smb.csi.k8s.io",
		VolumeBindingMode: ptr.To(storagev1.VolumeBindingImmediate),
	}
}

// nvmeshClass mirrors the encrypted cache StorageClass in pkg/storage.
func nvmeshClass(name, secretNS string) *storagev1.StorageClass {
	return &storagev1.StorageClass{
		ObjectMeta:  metav1.ObjectMeta{Name: name},
		Provisioner: "nvmesh-csi.excelero.com",
		Parameters: map[string]string{
			"vpg":                       "DEFAULT_CONCATENATED_VPG",
			"csi.storage.k8s.io/fstype": "xfs",
			"csi.storage.k8s.io/node-stage-secret-name":      "nvmesh-key",
			"csi.storage.k8s.io/node-stage-secret-namespace": secretNS,
		},
	}
}

// agentWebhook mirrors a webhook the operator registers: the agent's Service,
// namespaced pods, in namespaces carrying NVCA's workload label.
func agentWebhook() *admissionregistrationv1.MutatingWebhookConfiguration {
	return &admissionregistrationv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: "nvca"},
		Webhooks: []admissionregistrationv1.MutatingWebhook{{
			Name: "nvca-mutating-webhook.nvca.nvcf.nvidia.io",
			ClientConfig: admissionregistrationv1.WebhookClientConfig{
				Service: &admissionregistrationv1.ServiceReference{Namespace: systemNS, Name: "nvca", Path: ptr.To("/mutate")},
			},
			NamespaceSelector: &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{
				Key: witKey, Operator: metav1.LabelSelectorOpIn, Values: []string{"miniservice", "pod_spec"}}}},
			Rules: []admissionregistrationv1.RuleWithOperations{{
				Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
				Rule: admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"v1"},
					Resources: []string{"pods"}, Scope: ptr.To(admissionregistrationv1.NamespacedScope)},
			}},
			SideEffects:             ptr.To(admissionregistrationv1.SideEffectClassNone),
			AdmissionReviewVersions: []string{"v1"},
			FailurePolicy:           ptr.To(admissionregistrationv1.Ignore),
		}},
	}
}

func mustUnmarshal(t *testing.T, data []byte, into any) {
	t.Helper()
	if err := json.Unmarshal(data, into); err != nil {
		t.Fatal(err)
	}
}
