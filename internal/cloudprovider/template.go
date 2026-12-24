// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package cloudprovider

import (
	"context"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/siderolabs/omni/client/api/omni/specs"
	"github.com/siderolabs/omni/client/pkg/omni/resources/omni"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
)

// maxPodsPerNode is the kubelet default.
const maxPodsPerNode = 110

func (h *Handler) templateNode(ctx context.Context, ng nodeGroup) ([]byte, error) {
	machineSetNodes, err := safe.StateListAll[*omni.MachineSetNode](ctx, h.state(), h.inCluster(resource.LabelEqual(omni.LabelMachineSet, ng.id())))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to list the machine set nodes of %q: %s", ng.id(), err)
	}

	for machineSetNode := range machineSetNodes.All() {
		machineStatus, err := safe.StateGetByID[*omni.MachineStatus](ctx, h.state(), machineSetNode.Metadata().ID())
		if err != nil {
			if isNotFound(err) {
				continue
			}

			return nil, status.Errorf(codes.Internal, "failed to get machine status %q: %s", machineSetNode.Metadata().ID(), err)
		}

		node, ok := buildTemplateNode(ng.id(), machineStatus.TypedSpec().Value.GetHardware())
		if !ok {
			continue
		}

		nodeBytes, err := node.Marshal()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "failed to marshal the template node: %s", err)
		}

		return nodeBytes, nil
	}

	return nil, status.Errorf(codes.Unimplemented, "node group %q has no machines to build the template node from", ng.id())
}

func buildTemplateNode(machineSetID string, hardware *specs.MachineStatusSpec_HardwareStatus) (*corev1.Node, bool) {
	var cpus uint32

	for _, processor := range hardware.GetProcessors() {
		if processor.GetThreadCount() > 0 {
			cpus += processor.GetThreadCount()
		} else {
			cpus += processor.GetCoreCount()
		}
	}

	memoryBytes := hardware.GetMemoryTotalBytes()
	if memoryBytes == 0 {
		for _, module := range hardware.GetMemoryModules() {
			memoryBytes += uint64(module.GetSizeMb()) * 1024 * 1024
		}
	}

	if cpus == 0 || memoryBytes == 0 {
		return nil, false
	}

	arch := hardware.GetArch()
	if arch == "" {
		arch = "amd64"
	}

	name := "template-" + machineSetID

	resources := corev1.ResourceList{
		corev1.ResourceCPU:    *apiresource.NewQuantity(int64(cpus), apiresource.DecimalSI),
		corev1.ResourceMemory: *apiresource.NewQuantity(int64(memoryBytes), apiresource.BinarySI),
		corev1.ResourcePods:   *apiresource.NewQuantity(maxPodsPerNode, apiresource.DecimalSI),
	}

	return &corev1.Node{
		Name: name,
		Labels: map[string]string{
			corev1.LabelHostname:   name,
			corev1.LabelOSStable:   "linux",
			corev1.LabelArchStable: arch,
		},
		Status: corev1.NodeStatus{
			Capacity:    resources,
			Allocatable: resources.DeepCopy(),
			Conditions: []corev1.NodeCondition{
				{
					Type:   corev1.NodeReady,
					Status: corev1.ConditionTrue,
				},
			},
		},
	}, true
}
