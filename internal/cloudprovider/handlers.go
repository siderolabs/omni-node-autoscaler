// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package cloudprovider

import (
	"context"
	"fmt"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/siderolabs/omni/client/api/omni/specs"
	"github.com/siderolabs/omni/client/pkg/omni/resources/omni"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	externalgrpc "k8s.io/autoscaler/cluster-autoscaler/cloudprovider/externalgrpc/protos"
)

// instanceErrorClassOther is the cluster autoscaler cloudprovider.OtherErrorClass.
const instanceErrorClassOther = 99

// NodeGroups returns the autoscaled worker machine sets of the caller's cluster.
func (h *Handler) NodeGroups(ctx context.Context, _ *externalgrpc.NodeGroupsRequest) (*externalgrpc.NodeGroupsResponse, error) {
	nodeGroups, err := h.listNodeGroups(ctx)
	if err != nil {
		return nil, err
	}

	response := &externalgrpc.NodeGroupsResponse{}

	for _, ng := range nodeGroups {
		response.NodeGroups = append(response.NodeGroups, toProtoNodeGroup(ng))
	}

	return response, nil
}

// NodeGroupForNode returns the node group of the node, an empty node group if the node is not autoscaled.
func (h *Handler) NodeGroupForNode(ctx context.Context, req *externalgrpc.NodeGroupForNodeRequest) (*externalgrpc.NodeGroupForNodeResponse, error) {
	notAutoscaled := &externalgrpc.NodeGroupForNodeResponse{NodeGroup: &externalgrpc.NodeGroup{}}

	requestID, ok := machineRequestID(req.GetNode().GetProviderID())
	if !ok {
		return notAutoscaled, nil
	}

	requestStatus, err := safe.StateGetByID[*omni.ClusterMachineRequestStatus](ctx, h.state(), requestID)
	if err != nil {
		if isNotFound(err) {
			return notAutoscaled, nil
		}

		return nil, status.Errorf(codes.Internal, "failed to get the status of machine request %q: %s", requestID, err)
	}

	machineSetID, ok := requestStatus.Metadata().Labels().Get(omni.LabelMachineSet)
	if !ok {
		return notAutoscaled, nil
	}

	ng, err := h.getNodeGroup(ctx, machineSetID)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return notAutoscaled, nil
		}

		return nil, err
	}

	return &externalgrpc.NodeGroupForNodeResponse{NodeGroup: toProtoNodeGroup(ng)}, nil
}

// NodeGroupTargetSize returns the current target size of the node group.
func (h *Handler) NodeGroupTargetSize(ctx context.Context, req *externalgrpc.NodeGroupTargetSizeRequest) (*externalgrpc.NodeGroupTargetSizeResponse, error) {
	ng, err := h.getNodeGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}

	return &externalgrpc.NodeGroupTargetSizeResponse{TargetSize: ng.targetSize()}, nil
}

// NodeGroupIncreaseSize increases the target size of the node group.
func (h *Handler) NodeGroupIncreaseSize(ctx context.Context, req *externalgrpc.NodeGroupIncreaseSizeRequest) (*externalgrpc.NodeGroupIncreaseSizeResponse, error) {
	if req.GetDelta() <= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "the delta must be positive, got %d", req.GetDelta())
	}

	ng, err := h.getNodeGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}

	instances, err := h.instances(ctx, ng)
	if err != nil {
		return nil, err
	}

	delta := req.GetDelta()

	target, err := h.updateScaleRequest(ctx, ng, instances, func(current int32) (scaleChange, error) {
		// compared without adding to avoid overflowing on huge deltas
		if delta > ng.maxSize()-current {
			return scaleChange{}, failedPrecondition("increasing the size of %q by %d would exceed the max size %d (current: %d)", ng.id(), delta, ng.maxSize(), current)
		}

		return scaleChange{target: current + delta}, nil
	})
	if err != nil {
		return nil, err
	}

	h.logger.Info("increased node group size", zapMachineSet(ng.id()), zap.Int32("delta", delta), zapTarget(target))

	return &externalgrpc.NodeGroupIncreaseSizeResponse{}, nil
}

// NodeGroupDecreaseTargetSize decreases the target size of the node group without removing any existing nodes.
//
// It only cancels the machines which haven't joined the cluster yet.
func (h *Handler) NodeGroupDecreaseTargetSize(ctx context.Context, req *externalgrpc.NodeGroupDecreaseTargetSizeRequest) (*externalgrpc.NodeGroupDecreaseTargetSizeResponse, error) {
	if req.GetDelta() >= 0 {
		return nil, status.Errorf(codes.InvalidArgument, "the delta must be negative, got %d", req.GetDelta())
	}

	ng, err := h.getNodeGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}

	instances, err := h.instances(ctx, ng)
	if err != nil {
		return nil, err
	}

	running := int32(0)

	for _, inst := range instances {
		if toInstance(inst).GetStatus().GetInstanceState() == externalgrpc.InstanceStatus_instanceRunning {
			running++
		}
	}

	// the delta is negative, compared without negating it to avoid overflowing on math.MinInt32
	delta := req.GetDelta()

	target, err := h.updateScaleRequest(ctx, ng, instances, func(current int32) (scaleChange, error) {
		if delta < -current {
			return scaleChange{}, failedPrecondition("decreasing the size of %q by %d would make it negative (current: %d)", ng.id(), -delta, current)
		}

		newTarget := current + delta

		if newTarget < ng.minSize() {
			return scaleChange{}, failedPrecondition("decreasing the size of %q by %d would go below the min size %d (current: %d)", ng.id(), delta, ng.minSize(), current)
		}

		if newTarget < running {
			return scaleChange{}, failedPrecondition("decreasing the size of %q by %d would remove existing nodes (current: %d, running: %d)", ng.id(), delta, current, running)
		}

		return scaleChange{target: newTarget}, nil
	})
	if err != nil {
		return nil, err
	}

	h.logger.Info("decreased node group target size", zapMachineSet(ng.id()), zap.Int32("delta", -delta), zapTarget(target))

	return &externalgrpc.NodeGroupDecreaseTargetSizeResponse{}, nil
}

// NodeGroupDeleteNodes removes the given nodes from the node group.
//
// The machine requests of the nodes are picked for removal and the target size is decreased in the same update
// of the scale request: the machine set controllers remove the picked machines first,
// so exactly the nodes picked by the cluster autoscaler are removed.
func (h *Handler) NodeGroupDeleteNodes(ctx context.Context, req *externalgrpc.NodeGroupDeleteNodesRequest) (*externalgrpc.NodeGroupDeleteNodesResponse, error) {
	ng, err := h.getNodeGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}

	instances, err := h.instances(ctx, ng)
	if err != nil {
		return nil, err
	}

	var (
		toDelete []string
		count    int32
	)

	for _, node := range req.GetNodes() {
		resources, resolveErr := h.instanceResources(ctx, ng, node.GetProviderID())
		if resolveErr != nil {
			return nil, resolveErr
		}

		// already on its way out, it is already accounted in the target size
		if resources.deleting() {
			continue
		}

		toDelete = append(toDelete, resources.requestID())
		count++
	}

	if count == 0 {
		return &externalgrpc.NodeGroupDeleteNodesResponse{}, nil
	}

	if current := ng.targetSize(); count > current || current-count < ng.minSize() {
		return nil, failedPrecondition("deleting %d nodes from %q would go below the min size %d (current: %d)", count, ng.id(), ng.minSize(), current)
	}

	target, err := h.updateScaleRequest(ctx, ng, instances, func(current int32) (scaleChange, error) {
		if count > current || current-count < ng.minSize() {
			return scaleChange{}, failedPrecondition("deleting %d nodes from %q would go below the min size %d (current: %d)", count, ng.id(), ng.minSize(), current)
		}

		return scaleChange{target: current - count, pick: toDelete}, nil
	})
	if err != nil {
		return nil, err
	}

	h.logger.Info("deleting nodes from node group", zapMachineSet(ng.id()), zap.Int32("count", count), zapTarget(target))

	return &externalgrpc.NodeGroupDeleteNodesResponse{}, nil
}

// NodeGroupNodes returns the instances of the node group: one instance per machine request.
func (h *Handler) NodeGroupNodes(ctx context.Context, req *externalgrpc.NodeGroupNodesRequest) (*externalgrpc.NodeGroupNodesResponse, error) {
	ng, err := h.getNodeGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}

	instances, err := h.instances(ctx, ng)
	if err != nil {
		return nil, err
	}

	response := &externalgrpc.NodeGroupNodesResponse{Instances: make([]*externalgrpc.Instance, 0, len(instances))}

	for _, inst := range instances {
		response.Instances = append(response.Instances, toInstance(inst))
	}

	return response, nil
}

// NodeGroupTemplateNodeInfo returns a template node built from the hardware of a machine already in the node group.
func (h *Handler) NodeGroupTemplateNodeInfo(ctx context.Context, req *externalgrpc.NodeGroupTemplateNodeInfoRequest) (*externalgrpc.NodeGroupTemplateNodeInfoResponse, error) {
	ng, err := h.getNodeGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}

	nodeBytes, err := h.templateNode(ctx, ng)
	if err != nil {
		return nil, err
	}

	return &externalgrpc.NodeGroupTemplateNodeInfoResponse{NodeBytes: nodeBytes}, nil
}

// NodeGroupGetOptions returns the autoscaling options of the node group which override the cluster autoscaler defaults.
//
// The cluster autoscaler takes every option from the response, an option missing there would be zeroed,
// so the response is the defaults it sent with the overrides from the machine set applied.
func (h *Handler) NodeGroupGetOptions(ctx context.Context, req *externalgrpc.NodeGroupAutoscalingOptionsRequest) (*externalgrpc.NodeGroupAutoscalingOptionsResponse, error) {
	ng, err := h.getNodeGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}

	if req.GetDefaults() == nil {
		return nil, status.Error(codes.InvalidArgument, "the defaults are not set")
	}

	options := proto.Clone(req.GetDefaults()).(*externalgrpc.NodeGroupAutoscalingOptions) //nolint:forcetypeassert,errcheck

	if unneeded := ng.allocation.GetAutoscaling().GetScaleDownUnneededTime(); unneeded != nil {
		options.ScaleDownUnneededDuration = durationpb.New(unneeded.AsDuration())
	}

	return &externalgrpc.NodeGroupAutoscalingOptionsResponse{NodeGroupAutoscalingOptions: options}, nil
}

// GPULabel returns the label of the nodes with GPUs, Omni doesn't set one.
func (h *Handler) GPULabel(context.Context, *externalgrpc.GPULabelRequest) (*externalgrpc.GPULabelResponse, error) {
	return &externalgrpc.GPULabelResponse{}, nil
}

// GetAvailableGPUTypes returns the available GPU types, Omni doesn't report any.
func (h *Handler) GetAvailableGPUTypes(context.Context, *externalgrpc.GetAvailableGPUTypesRequest) (*externalgrpc.GetAvailableGPUTypesResponse, error) {
	return &externalgrpc.GetAvailableGPUTypesResponse{}, nil
}

// Refresh is called before every cluster autoscaler loop, there is nothing to refresh.
func (h *Handler) Refresh(context.Context, *externalgrpc.RefreshRequest) (*externalgrpc.RefreshResponse, error) {
	return &externalgrpc.RefreshResponse{}, nil
}

// Cleanup is called when the cluster autoscaler stops, there is nothing to clean up.
func (h *Handler) Cleanup(context.Context, *externalgrpc.CleanupRequest) (*externalgrpc.CleanupResponse, error) {
	return &externalgrpc.CleanupResponse{}, nil
}

// instanceResources are the resources behind a cluster autoscaler instance.
type instanceResources struct {
	requestStatus  *omni.ClusterMachineRequestStatus
	machineSetNode *omni.MachineSetNode // can be nil, until the machine joins the machine set
}

func (r instanceResources) requestID() string {
	return r.requestStatus.Metadata().ID()
}

func (r instanceResources) deleting() bool {
	if r.requestStatus.Metadata().Phase() == resource.PhaseTearingDown {
		return true
	}

	if r.requestStatus.TypedSpec().Value.Stage == specs.ClusterMachineRequestStatusSpec_DEPROVISIONING {
		return true
	}

	return r.machineSetNode != nil && r.machineSetNode.Metadata().Phase() == resource.PhaseTearingDown
}

// instanceResources finds the resources of the instance by its provider ID and checks that it belongs to the node group.
func (h *Handler) instanceResources(ctx context.Context, ng nodeGroup, nodeProviderID string) (instanceResources, error) {
	requestID, ok := machineRequestID(nodeProviderID)
	if !ok {
		return instanceResources{}, status.Errorf(codes.InvalidArgument, "node provider ID %q is not an Omni provider ID", nodeProviderID)
	}

	requestStatus, err := safe.StateGetByID[*omni.ClusterMachineRequestStatus](ctx, h.state(), requestID)
	if err != nil {
		if isNotFound(err) {
			return instanceResources{}, status.Errorf(codes.NotFound, "machine request %q not found", requestID)
		}

		return instanceResources{}, status.Errorf(codes.Internal, "failed to get the status of machine request %q: %s", requestID, err)
	}

	if machineSetID, _ := requestStatus.Metadata().Labels().Get(omni.LabelMachineSet); machineSetID != ng.id() {
		return instanceResources{}, status.Errorf(codes.InvalidArgument, "machine request %q doesn't belong to the node group %q", requestID, ng.id())
	}

	return h.resolveInstanceResources(ctx, requestStatus)
}

func (h *Handler) resolveInstanceResources(ctx context.Context, requestStatus *omni.ClusterMachineRequestStatus) (instanceResources, error) {
	resources := instanceResources{requestStatus: requestStatus}

	machineID := requestStatus.TypedSpec().Value.MachineUuid
	if machineID == "" {
		return resources, nil
	}

	machineSetNode, err := safe.StateGetByID[*omni.MachineSetNode](ctx, h.state(), machineID)
	if err != nil && !isNotFound(err) {
		return instanceResources{}, status.Errorf(codes.Internal, "failed to get machine set node %q: %s", machineID, err)
	}

	resources.machineSetNode = machineSetNode

	return resources, nil
}

// instances returns the resources of the cluster autoscaler instances of the node group.
//
// Every machine request of the machine set has a status in the cluster, which is what the service account can read.
func (h *Handler) instances(ctx context.Context, ng nodeGroup) ([]instanceResources, error) {
	requestStatuses, err := safe.StateListAll[*omni.ClusterMachineRequestStatus](ctx, h.state(), h.inCluster(resource.LabelEqual(omni.LabelMachineSet, ng.id())))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to list the machine requests of %q: %s", ng.id(), err)
	}

	instances := make([]instanceResources, 0, requestStatuses.Len())

	for requestStatus := range requestStatuses.All() {
		resources, err := h.resolveInstanceResources(ctx, requestStatus)
		if err != nil {
			return nil, err
		}

		instances = append(instances, resources)
	}

	return instances, nil
}

func toInstance(resources instanceResources) *externalgrpc.Instance {
	instance := &externalgrpc.Instance{
		Id: providerID(resources.requestID()),
		Status: &externalgrpc.InstanceStatus{
			InstanceState: externalgrpc.InstanceStatus_instanceCreating,
		},
	}

	requestStatus := resources.requestStatus

	switch {
	case resources.deleting():
		instance.Status.InstanceState = externalgrpc.InstanceStatus_instanceDeleting
	case requestStatus.TypedSpec().Value.Stage == specs.ClusterMachineRequestStatusSpec_FAILED:
		// the cluster autoscaler backs off the node group and removes the instance
		instance.Status.ErrorInfo = &externalgrpc.InstanceErrorInfo{
			ErrorCode:          "ProvisionFailed",
			ErrorMessage:       requestStatus.TypedSpec().Value.Error,
			InstanceErrorClass: instanceErrorClassOther,
		}
	default:
		if _, inUse := requestStatus.Metadata().Labels().Get(omni.LabelMachineRequestInUse); inUse {
			instance.Status.InstanceState = externalgrpc.InstanceStatus_instanceRunning
		}
	}

	return instance
}

func toProtoNodeGroup(ng nodeGroup) *externalgrpc.NodeGroup {
	return &externalgrpc.NodeGroup{
		Id:      ng.id(),
		MinSize: ng.minSize(),
		MaxSize: ng.maxSize(),
		Debug:   fmt.Sprintf("Omni machine set %s (machine class %s)", ng.id(), ng.allocation.GetName()),
	}
}

func zapMachineSet(id string) zap.Field {
	return zap.String("machine_set", id)
}

func zapTarget(target int32) zap.Field {
	return zap.Int32("target", target)
}
