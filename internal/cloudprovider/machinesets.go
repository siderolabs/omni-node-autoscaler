// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package cloudprovider

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/siderolabs/omni/client/api/omni/specs"
	"github.com/siderolabs/omni/client/pkg/omni/resources/omni"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// nodeGroup is an autoscaled machine set with its scale request.
type nodeGroup struct {
	machineSet   *omni.MachineSet
	allocation   *specs.MachineSetSpec_MachineAllocation
	scaleRequest *omni.MachineSetScaleRequest
}

func (ng nodeGroup) id() string {
	return ng.machineSet.Metadata().ID()
}

func (ng nodeGroup) minSize() int32 {
	return ng.allocation.GetAutoscaling().GetMinCount()
}

func (ng nodeGroup) maxSize() int32 {
	return ng.allocation.GetAutoscaling().GetMaxCount()
}

// targetSize returns the effective target size: the requested size clamped to the bounds.
func (ng nodeGroup) targetSize() int32 {
	return omni.ClampAutoscaledMachineCount(ng.allocation, ng.scaleRequest.TypedSpec().Value.TargetCount)
}

// isAutoscaledWorkerMachineSet reports whether the machine set belongs to the cluster autoscaler.
//
// The machine set is not checked to be in the cluster: lists are always filtered by the cluster label,
// and the service account can't read the machine sets of other clusters.
func isAutoscaledWorkerMachineSet(machineSet *omni.MachineSet) bool {
	if machineSet.Metadata().Phase() != resource.PhaseRunning {
		return false
	}

	if _, isWorker := machineSet.Metadata().Labels().Get(omni.LabelWorkerRole); !isWorker {
		return false
	}

	return omni.IsAutoscaled(omni.GetMachineAllocation(machineSet))
}

// isNotFound reports whether the resource doesn't exist or belongs to another cluster:
// the service account can't read the resources of other clusters, and they look the same as missing ones.
func isNotFound(err error) bool {
	if state.IsNotFoundError(err) {
		return true
	}

	code := status.Code(err)

	return code == codes.NotFound || code == codes.PermissionDenied
}

// listNodeGroups returns the autoscaled worker machine sets of the cluster.
func (h *Handler) listNodeGroups(ctx context.Context) ([]nodeGroup, error) {
	machineSets, err := safe.StateListAll[*omni.MachineSet](ctx, h.state(), h.inCluster(resource.LabelExists(omni.LabelWorkerRole)))
	if err != nil {
		return nil, apiError(err, "failed to list machine sets")
	}

	var nodeGroups []nodeGroup

	for machineSet := range machineSets.All() {
		if !isAutoscaledWorkerMachineSet(machineSet) {
			continue
		}

		ng, err := h.nodeGroupFromMachineSet(ctx, machineSet)
		if err != nil {
			return nil, err
		}

		nodeGroups = append(nodeGroups, ng)
	}

	return nodeGroups, nil
}

// getNodeGroup returns the autoscaled worker machine set of the cluster by its ID.
func (h *Handler) getNodeGroup(ctx context.Context, id string) (nodeGroup, error) {
	if id == "" {
		return nodeGroup{}, status.Error(codes.InvalidArgument, "node group id is required")
	}

	machineSet, err := safe.StateGetByID[*omni.MachineSet](ctx, h.state(), id)
	if err != nil {
		if isNotFound(err) {
			return nodeGroup{}, status.Errorf(codes.NotFound, "node group %q not found", id)
		}

		return nodeGroup{}, status.Errorf(codes.Internal, "failed to get machine set %q: %s", id, err)
	}

	if !isAutoscaledWorkerMachineSet(machineSet) {
		return nodeGroup{}, status.Errorf(codes.NotFound, "node group %q not found", id)
	}

	return h.nodeGroupFromMachineSet(ctx, machineSet)
}

// nodeGroupFromMachineSet builds the node group, creating the scale request if the machine set doesn't have one yet.
//
// The machine set controllers don't allocate any machines to an autoscaled machine set until it has a scale request,
// so the first request starts with the minimum size.
func (h *Handler) nodeGroupFromMachineSet(ctx context.Context, machineSet *omni.MachineSet) (nodeGroup, error) {
	ng := nodeGroup{
		machineSet: machineSet,
		allocation: omni.GetMachineAllocation(machineSet),
	}

	st := h.state()

	scaleRequest, err := safe.StateGetByID[*omni.MachineSetScaleRequest](ctx, h.state(), machineSet.Metadata().ID())
	if err != nil && !isNotFound(err) {
		return ng, err
	}

	if scaleRequest != nil {
		ng.scaleRequest = scaleRequest

		return ng, nil
	}

	scaleRequest = omni.NewMachineSetScaleRequest(machineSet.Metadata().ID())

	scaleRequest.Metadata().Labels().Set(omni.LabelCluster, h.clusterID)
	scaleRequest.Metadata().Labels().Set(omni.LabelMachineSet, machineSet.Metadata().ID())
	scaleRequest.TypedSpec().Value.TargetCount = ng.minSize()

	if err = st.Create(ctx, scaleRequest); err != nil && !state.IsConflictError(err) {
		return ng, fmt.Errorf("failed to create the scale request of the autoscaled machine set %q: %w", machineSet.Metadata().ID(), err)
	}

	h.logger.Info("created the scale request of the autoscaled machine set",
		zapMachineSet(machineSet.Metadata().ID()), zapTarget(scaleRequest.TypedSpec().Value.TargetCount))

	ng.scaleRequest = scaleRequest

	return ng, nil
}

// scaleChange is a change of the scale request.
type scaleChange struct {
	// pick are the machine requests to add to the ones picked for removal.
	pick []string
	// target is the new target size.
	target int32
}

// updateScaleRequest changes the scale request of the node group atomically.
//
// The update function gets the current effective target size and returns the change.
// The requests picked for removal before which are no longer instances of the node group are dropped,
// so the list only holds the removals which are still pending.
func (h *Handler) updateScaleRequest(ctx context.Context, ng nodeGroup, instances []instanceResources, update func(current int32) (scaleChange, error)) (int32, error) {
	live := make(map[string]struct{}, len(instances))

	for _, inst := range instances {
		live[inst.requestID()] = struct{}{}
	}

	var newTarget int32

	if _, err := safe.StateUpdateWithConflicts(ctx, h.state(), ng.scaleRequest.Metadata(), func(res *omni.MachineSetScaleRequest) error {
		current := omni.ClampAutoscaledMachineCount(ng.allocation, res.TypedSpec().Value.TargetCount)

		change, err := update(current)
		if err != nil {
			return err
		}

		newTarget = change.target
		res.TypedSpec().Value.TargetCount = change.target

		var picked []string

		for _, id := range slices.Concat(res.TypedSpec().Value.DeleteRequestIds, change.pick) {
			if _, ok := live[id]; ok && !slices.Contains(picked, id) {
				picked = append(picked, id)
			}
		}

		res.TypedSpec().Value.DeleteRequestIds = picked

		return nil
	}); err != nil {
		if _, ok := status.FromError(err); ok {
			return 0, err
		}

		return 0, apiError(err, fmt.Sprintf("failed to update the scale request of %q", ng.id()))
	}

	return newTarget, nil
}

// machineRequestID returns the machine request ID from the Kubernetes node provider ID.
func machineRequestID(providerID string) (string, bool) {
	id, ok := strings.CutPrefix(providerID, ProviderIDPrefix)
	if !ok || id == "" {
		return "", false
	}

	return id, true
}

// providerID returns the Kubernetes node provider ID of the machine request.
func providerID(machineRequestID string) string {
	return ProviderIDPrefix + machineRequestID
}

// apiError keeps the access errors of the Omni API, so the cluster autoscaler logs show the service account can't do it,
// and wraps the others as internal errors.
func apiError(err error, msg string) error {
	switch status.Code(err) { //nolint:exhaustive
	case codes.PermissionDenied, codes.Unauthenticated:
		return err
	default:
		return status.Errorf(codes.Internal, "%s: %s", msg, err)
	}
}

func failedPrecondition(format string, args ...any) error {
	return status.Error(codes.FailedPrecondition, fmt.Sprintf(format, args...))
}
