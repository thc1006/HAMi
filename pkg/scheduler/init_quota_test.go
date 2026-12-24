/*
Copyright 2026 The HAMi Authors.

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

package scheduler

import (
	"testing"

	"gotest.tools/v3/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	extenderv1 "k8s.io/kube-scheduler/extender/v1"

	"github.com/Project-HAMi/HAMi/pkg/device"
	"github.com/Project-HAMi/HAMi/pkg/device/nvidia"
	"github.com/Project-HAMi/HAMi/pkg/util/client"
)

// A pod that the webhook admits must fit an empty node with enough GPUs.
func TestInitContainerQuotaWebhookMatchesFilter(t *testing.T) {
	container := func(name, gpus, mem string) corev1.Container {
		return corev1.Container{Name: name, Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			"hami.io/gpu":    resource.MustParse(gpus),
			"hami.io/gpumem": resource.MustParse(mem),
		}}}
	}
	for _, limit := range []string{"2999", "3500", "4000"} {
		t.Run(limit, func(t *testing.T) {
			resetQuotaManager(t)
			initNvidiaDevices(t)

			pod := gpuPod("team-a", "init-quota", "init-quota-uid")
			pod.Spec.InitContainers = []corev1.Container{container("init", "1", "3000")}
			pod.Spec.Containers = []corev1.Container{container("app", "2", "1000")}

			s := schedulerWithPods(t, pod)
			t.Cleanup(s.Stop)
			previous := client.KubeClient
			client.KubeClient = s.kubeClient
			t.Cleanup(func() { client.KubeClient = previous })
			node := makeNodeWithLabels("n1", nil)
			s.nodeLister = newTestNodeLister(t, node)
			s.addNode("n1", &device.NodeInfo{ID: "n1", Node: node, Devices: map[string][]device.DeviceInfo{
				nvidia.NvidiaGPUDevice: {makeGPUDeviceInfo("gpu-0", 0, 10), makeGPUDeviceInfo("gpu-1", 1, 10)},
			}})
			addQuota(t, s.quotaManager, pod.Namespace, "hami.io/gpumem", limit)

			webhookErr := fitResourceQuota(pod)
			result, err := s.Filter(extenderv1.ExtenderArgs{Pod: pod, NodeNames: &[]string{"n1"}})
			assert.NilError(t, err)
			placed := result.NodeNames != nil && len(*result.NodeNames) == 1
			if admitted := webhookErr == nil; admitted != placed {
				t.Errorf("webhook admits the pod: %t (%v), Filter places it: %t %v", admitted, webhookErr, placed, result.FailedNodes)
			}
		})
	}
}
