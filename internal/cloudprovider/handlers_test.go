// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package cloudprovider_test

import (
	"context"
	"testing"
	"time"

	"github.com/cosi-project/runtime/pkg/safe"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/cosi-project/runtime/pkg/state/impl/inmem"
	"github.com/siderolabs/omni/client/api/omni/specs"
	"github.com/siderolabs/omni/client/pkg/omni/resources/omni"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	corev1 "k8s.io/api/core/v1"
	externalgrpc "k8s.io/autoscaler/cluster-autoscaler/cloudprovider/externalgrpc/protos"

	"github.com/siderolabs/omni-node-autoscaler/internal/cloudprovider"
)

const (
	clusterA = "cluster-a"
	clusterB = "cluster-b"
)

// testEnv is an in-memory Omni state.
//
// The handlers manage cluster-a. Omni checks that the service account of the cluster autoscaler can only access
// its own cluster, these tests check that the handlers keep to that cluster on their own.
type testEnv struct {
	internal state.State
	handler  *cloudprovider.Handler
	// caller is the context of the handler calls
	caller context.Context //nolint:containedctx
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()

	st := state.WrapCore(inmem.NewState())

	return &testEnv{
		internal: st,
		handler:  cloudprovider.NewHandler(st, clusterA, zaptest.NewLogger(t)),
		caller:   t.Context(),
	}
}

func internalCtx(t *testing.T) context.Context {
	return t.Context()
}

func (env *testEnv) createMachineSet(t *testing.T, id, cluster string, allocation *specs.MachineSetSpec_MachineAllocation) *omni.MachineSet {
	t.Helper()

	machineSet := omni.NewMachineSet(id)
	machineSet.Metadata().Labels().Set(omni.LabelCluster, cluster)

	machineSet.Metadata().Labels().Set(omni.LabelWorkerRole, "")

	machineSet.TypedSpec().Value.MachineAllocation = allocation

	require.NoError(t, env.internal.Create(internalCtx(t), machineSet))

	return machineSet
}

// createInstance creates the status of a machine request of the machine set and, if machineID is not empty,
// the cluster machine and the machine set node of the machine created for it.
func (env *testEnv) createInstance(t *testing.T, machineSet *omni.MachineSet, requestID, machineID string,
	stage specs.ClusterMachineRequestStatusSpec_Stage, inUse bool,
) {
	t.Helper()

	ctx := internalCtx(t)
	cluster, _ := machineSet.Metadata().Labels().Get(omni.LabelCluster)

	requestStatus := omni.NewClusterMachineRequestStatus(requestID)
	requestStatus.Metadata().Labels().Set(omni.LabelCluster, cluster)
	requestStatus.Metadata().Labels().Set(omni.LabelMachineSet, machineSet.Metadata().ID())
	requestStatus.TypedSpec().Value.Stage = stage
	requestStatus.TypedSpec().Value.MachineUuid = machineID

	if stage == specs.ClusterMachineRequestStatusSpec_FAILED {
		requestStatus.TypedSpec().Value.Error = "out of capacity"
	}

	if inUse {
		requestStatus.Metadata().Labels().Set(omni.LabelMachineRequestInUse, "")
	}

	require.NoError(t, env.internal.Create(ctx, requestStatus))

	if machineID == "" {
		return
	}

	clusterMachine := omni.NewClusterMachine(machineID)
	clusterMachine.Metadata().Labels().Set(omni.LabelCluster, cluster)

	require.NoError(t, env.internal.Create(ctx, clusterMachine))

	machineSetNode := omni.NewMachineSetNode(machineID, machineSet)
	machineSetNode.Metadata().Labels().Set(omni.LabelCluster, cluster)
	machineSetNode.Metadata().Labels().Set(omni.LabelMachineSet, machineSet.Metadata().ID())
	machineSetNode.Metadata().Labels().Set(omni.LabelMachineRequest, requestID)

	require.NoError(t, env.internal.Create(ctx, machineSetNode))
}

// scaleRequest returns the scale request of the a-auto machine set.
func (env *testEnv) scaleRequest(t *testing.T) *omni.MachineSetScaleRequest {
	t.Helper()

	scaleRequest, err := safe.StateGetByID[*omni.MachineSetScaleRequest](internalCtx(t), env.internal, "a-auto")
	require.NoError(t, err)

	return scaleRequest
}

func autoAllocation(minCount, maxCount int32) *specs.MachineSetSpec_MachineAllocation {
	return &specs.MachineSetSpec_MachineAllocation{
		Name:           "auto-class",
		AllocationType: specs.MachineSetSpec_MachineAllocation_Auto,
		Autoscaling: &specs.MachineSetSpec_MachineAllocation_Autoscaling{
			MinCount: minCount,
			MaxCount: maxCount,
		},
	}
}

func TestNodeGroups(t *testing.T) {
	t.Parallel()

	env := newTestEnv(t)

	env.createMachineSet(t, "a-auto", clusterA, autoAllocation(1, 3))
	env.createMachineSet(t, "a-static", clusterA, &specs.MachineSetSpec_MachineAllocation{
		Name:           "static-class",
		MachineCount:   2,
		AllocationType: specs.MachineSetSpec_MachineAllocation_Static,
	})
	env.createMachineSet(t, "a-manual", clusterA, nil)
	env.createMachineSet(t, "b-auto", clusterB, autoAllocation(0, 5))

	resp, err := env.handler.NodeGroups(env.caller, &externalgrpc.NodeGroupsRequest{})
	require.NoError(t, err)

	require.Len(t, resp.NodeGroups, 1)
	assert.Equal(t, "a-auto", resp.NodeGroups[0].Id)
	assert.EqualValues(t, 1, resp.NodeGroups[0].MinSize)
	assert.EqualValues(t, 3, resp.NodeGroups[0].MaxSize)

	// the scale request is created on the first call, with the min size
	scaleRequest := env.scaleRequest(t)
	assert.EqualValues(t, 1, scaleRequest.TypedSpec().Value.TargetCount)

	cluster, _ := scaleRequest.Metadata().Labels().Get(omni.LabelCluster)
	assert.Equal(t, clusterA, cluster)

	machineSet, _ := scaleRequest.Metadata().Labels().Get(omni.LabelMachineSet)
	assert.Equal(t, "a-auto", machineSet)

	// reading the machine sets of another cluster by ID is denied by Omni authz, which the in-memory state doesn't have,
	// so it is covered by the Omni integration tests instead

	// a static machine set is not a node group
	_, err = env.handler.NodeGroupTargetSize(env.caller, &externalgrpc.NodeGroupTargetSizeRequest{Id: "a-static"})
	require.Equal(t, codes.NotFound, status.Code(err))
}

func TestScaling(t *testing.T) {
	t.Parallel()

	env := newTestEnv(t)

	machineSet := env.createMachineSet(t, "a-auto", clusterA, autoAllocation(1, 3))

	targetSize := func() int32 {
		resp, err := env.handler.NodeGroupTargetSize(env.caller, &externalgrpc.NodeGroupTargetSizeRequest{Id: "a-auto"})
		require.NoError(t, err)

		return resp.TargetSize
	}

	assert.EqualValues(t, 1, targetSize())

	_, err := env.handler.NodeGroupIncreaseSize(env.caller, &externalgrpc.NodeGroupIncreaseSizeRequest{Id: "a-auto", Delta: 2})
	require.NoError(t, err)

	assert.EqualValues(t, 3, targetSize())

	_, err = env.handler.NodeGroupIncreaseSize(env.caller, &externalgrpc.NodeGroupIncreaseSizeRequest{Id: "a-auto", Delta: 1})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "max size must be enforced")

	_, err = env.handler.NodeGroupIncreaseSize(env.caller, &externalgrpc.NodeGroupIncreaseSizeRequest{Id: "a-auto", Delta: 0})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// two machines are running, one is still being provisioned
	env.createInstance(t, machineSet, "req-1", "machine-1", specs.ClusterMachineRequestStatusSpec_PROVISIONED, true)
	env.createInstance(t, machineSet, "req-2", "machine-2", specs.ClusterMachineRequestStatusSpec_PROVISIONED, true)
	env.createInstance(t, machineSet, "req-3", "", specs.ClusterMachineRequestStatusSpec_PROVISIONING, false)

	_, err = env.handler.NodeGroupDecreaseTargetSize(env.caller, &externalgrpc.NodeGroupDecreaseTargetSizeRequest{Id: "a-auto", Delta: -2})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "decreasing the target size must not remove running nodes")

	_, err = env.handler.NodeGroupDecreaseTargetSize(env.caller, &externalgrpc.NodeGroupDecreaseTargetSizeRequest{Id: "a-auto", Delta: -1})
	require.NoError(t, err)

	assert.EqualValues(t, 2, targetSize())

	// the bounds changed under the scale request: the target is clamped
	_, err = safe.StateUpdateWithConflicts(internalCtx(t), env.internal, machineSet.Metadata(), func(res *omni.MachineSet) error {
		res.TypedSpec().Value.MachineAllocation.Autoscaling.MinCount = 4
		res.TypedSpec().Value.MachineAllocation.Autoscaling.MaxCount = 6

		return nil
	})
	require.NoError(t, err)

	assert.EqualValues(t, 4, targetSize())
}

func TestNodeGroupNodes(t *testing.T) {
	t.Parallel()

	env := newTestEnv(t)

	machineSet := env.createMachineSet(t, "a-auto", clusterA, autoAllocation(0, 5))
	otherCluster := env.createMachineSet(t, "b-auto", clusterB, autoAllocation(0, 5))

	env.createInstance(t, machineSet, "req-running", "machine-1", specs.ClusterMachineRequestStatusSpec_PROVISIONED, true)
	env.createInstance(t, machineSet, "req-provisioning", "", specs.ClusterMachineRequestStatusSpec_PROVISIONING, false)
	env.createInstance(t, machineSet, "req-pending", "", specs.ClusterMachineRequestStatusSpec_PENDING, false)
	env.createInstance(t, machineSet, "req-failed", "", specs.ClusterMachineRequestStatusSpec_FAILED, false)
	env.createInstance(t, machineSet, "req-deprovisioning", "machine-4", specs.ClusterMachineRequestStatusSpec_DEPROVISIONING, true)
	env.createInstance(t, otherCluster, "req-b", "machine-other-cluster", specs.ClusterMachineRequestStatusSpec_PROVISIONED, true)

	resp, err := env.handler.NodeGroupNodes(env.caller, &externalgrpc.NodeGroupNodesRequest{Id: "a-auto"})
	require.NoError(t, err)

	instances := map[string]*externalgrpc.Instance{}
	for _, instance := range resp.Instances {
		instances[instance.Id] = instance
	}

	require.Len(t, instances, 5)

	assert.Equal(t, externalgrpc.InstanceStatus_instanceRunning, instances["omni://req-running"].Status.InstanceState)
	assert.Equal(t, externalgrpc.InstanceStatus_instanceCreating, instances["omni://req-provisioning"].Status.InstanceState)
	assert.Equal(t, externalgrpc.InstanceStatus_instanceCreating, instances["omni://req-pending"].Status.InstanceState)
	assert.Equal(t, externalgrpc.InstanceStatus_instanceDeleting, instances["omni://req-deprovisioning"].Status.InstanceState)

	failed := instances["omni://req-failed"]
	assert.Equal(t, externalgrpc.InstanceStatus_instanceCreating, failed.Status.InstanceState)
	require.NotNil(t, failed.Status.ErrorInfo)
	assert.Equal(t, "ProvisionFailed", failed.Status.ErrorInfo.ErrorCode)
	assert.Equal(t, "out of capacity", failed.Status.ErrorInfo.ErrorMessage)

	// node group of the node
	nodeGroup, err := env.handler.NodeGroupForNode(env.caller, &externalgrpc.NodeGroupForNodeRequest{
		Node: &externalgrpc.ExternalGrpcNode{ProviderID: "omni://req-running"},
	})
	require.NoError(t, err)
	assert.Equal(t, "a-auto", nodeGroup.NodeGroup.Id)

	// the nodes which are not autoscaled
	for _, providerID := range []string{"", "aws:///us-east-1a/i-1", "omni://unknown"} {
		nodeGroup, err = env.handler.NodeGroupForNode(env.caller, &externalgrpc.NodeGroupForNodeRequest{
			Node: &externalgrpc.ExternalGrpcNode{ProviderID: providerID},
		})
		require.NoError(t, err)
		assert.Empty(t, nodeGroup.NodeGroup.Id, "provider ID %q is not autoscaled", providerID)
	}
}

func TestDeleteNodes(t *testing.T) {
	t.Parallel()

	env := newTestEnv(t)

	machineSet := env.createMachineSet(t, "a-auto", clusterA, autoAllocation(1, 5))
	other := env.createMachineSet(t, "a-auto-other", clusterA, autoAllocation(0, 5))

	_, err := env.handler.NodeGroupIncreaseSize(env.caller, &externalgrpc.NodeGroupIncreaseSizeRequest{Id: "a-auto", Delta: 2})
	require.NoError(t, err)

	require.EqualValues(t, 3, env.scaleRequest(t).TypedSpec().Value.TargetCount)

	env.createInstance(t, machineSet, "req-1", "machine-1", specs.ClusterMachineRequestStatusSpec_PROVISIONED, true)
	env.createInstance(t, machineSet, "req-2", "machine-2", specs.ClusterMachineRequestStatusSpec_PROVISIONED, true)
	env.createInstance(t, machineSet, "req-3", "", specs.ClusterMachineRequestStatusSpec_PROVISIONING, false)
	env.createInstance(t, other, "req-other", "machine-other", specs.ClusterMachineRequestStatusSpec_PROVISIONED, true)

	deleteNodes := func(providerIDs ...string) error {
		nodes := make([]*externalgrpc.ExternalGrpcNode, 0, len(providerIDs))
		for _, id := range providerIDs {
			nodes = append(nodes, &externalgrpc.ExternalGrpcNode{ProviderID: id})
		}

		_, deleteErr := env.handler.NodeGroupDeleteNodes(env.caller, &externalgrpc.NodeGroupDeleteNodesRequest{Id: "a-auto", Nodes: nodes})

		return deleteErr
	}

	// a node of another node group
	require.Equal(t, codes.InvalidArgument, status.Code(deleteNodes("omni://req-other")))

	// going below the min size changes nothing
	require.Equal(t, codes.FailedPrecondition, status.Code(deleteNodes("omni://req-1", "omni://req-2", "omni://req-3")))

	scaleRequest := env.scaleRequest(t)
	require.EqualValues(t, 3, scaleRequest.TypedSpec().Value.TargetCount)
	require.Empty(t, scaleRequest.TypedSpec().Value.DeleteRequestIds)

	// the request is picked and the target is lowered in the same update
	require.NoError(t, deleteNodes("omni://req-2"))

	scaleRequest = env.scaleRequest(t)
	require.EqualValues(t, 2, scaleRequest.TypedSpec().Value.TargetCount)
	require.Equal(t, []string{"req-2"}, scaleRequest.TypedSpec().Value.DeleteRequestIds)

	// the node which is already being deleted is not counted twice
	_, err = env.internal.Teardown(internalCtx(t), omni.NewMachineSetNode("machine-2", machineSet).Metadata())
	require.NoError(t, err)

	require.NoError(t, deleteNodes("omni://req-2"))
	require.EqualValues(t, 2, env.scaleRequest(t).TypedSpec().Value.TargetCount)

	// the removed request is dropped from the picks on the next change
	require.NoError(t, env.internal.Destroy(internalCtx(t), omni.NewClusterMachineRequestStatus("req-2").Metadata()))

	require.NoError(t, deleteNodes("omni://req-3"))

	scaleRequest = env.scaleRequest(t)
	require.EqualValues(t, 1, scaleRequest.TypedSpec().Value.TargetCount)
	require.Equal(t, []string{"req-3"}, scaleRequest.TypedSpec().Value.DeleteRequestIds)
}

func TestTemplateNodeInfo(t *testing.T) {
	t.Parallel()

	env := newTestEnv(t)

	machineSet := env.createMachineSet(t, "a-auto", clusterA, autoAllocation(0, 5))

	// no machines yet
	_, err := env.handler.NodeGroupTemplateNodeInfo(env.caller, &externalgrpc.NodeGroupTemplateNodeInfoRequest{Id: "a-auto"})
	require.Equal(t, codes.Unimplemented, status.Code(err))

	env.createInstance(t, machineSet, "req-1", "machine-1", specs.ClusterMachineRequestStatusSpec_PROVISIONED, true)

	machineStatus := omni.NewMachineStatus("machine-1")
	machineStatus.TypedSpec().Value.Hardware = &specs.MachineStatusSpec_HardwareStatus{
		Processors: []*specs.MachineStatusSpec_HardwareStatus_Processor{
			{CoreCount: 4, ThreadCount: 8},
		},
		MemoryModules: []*specs.MachineStatusSpec_HardwareStatus_MemoryModule{
			{SizeMb: 8192},
			{SizeMb: 8192},
		},
		Arch: "arm64",
	}

	require.NoError(t, env.internal.Create(internalCtx(t), machineStatus))

	resp, err := env.handler.NodeGroupTemplateNodeInfo(env.caller, &externalgrpc.NodeGroupTemplateNodeInfoRequest{Id: "a-auto"})
	require.NoError(t, err)

	var node corev1.Node

	require.NoError(t, node.Unmarshal(resp.NodeBytes))

	assert.Equal(t, "template-a-auto", node.Name)
	assert.Equal(t, "arm64", node.Labels[corev1.LabelArchStable])
	assert.Equal(t, "linux", node.Labels[corev1.LabelOSStable])

	cpu := node.Status.Allocatable[corev1.ResourceCPU]
	memory := node.Status.Allocatable[corev1.ResourceMemory]
	pods := node.Status.Allocatable[corev1.ResourcePods]

	assert.EqualValues(t, 8, cpu.Value())
	assert.EqualValues(t, int64(16)<<30, memory.Value())
	assert.EqualValues(t, 110, pods.Value())

	// the reported total memory takes precedence over the modules
	_, err = safe.StateUpdateWithConflicts(internalCtx(t), env.internal, machineStatus.Metadata(), func(res *omni.MachineStatus) error {
		res.TypedSpec().Value.Hardware.MemoryTotalBytes = 15 << 30

		return nil
	})
	require.NoError(t, err)

	resp, err = env.handler.NodeGroupTemplateNodeInfo(env.caller, &externalgrpc.NodeGroupTemplateNodeInfoRequest{Id: "a-auto"})
	require.NoError(t, err)

	require.NoError(t, node.Unmarshal(resp.NodeBytes))

	memory = node.Status.Capacity[corev1.ResourceMemory]
	assert.EqualValues(t, int64(15)<<30, memory.Value())
}

func TestTornDownMachineSetIsNotANodeGroup(t *testing.T) {
	t.Parallel()

	env := newTestEnv(t)

	machineSet := env.createMachineSet(t, "a-auto", clusterA, autoAllocation(1, 3))

	_, err := env.internal.Teardown(internalCtx(t), machineSet.Metadata())
	require.NoError(t, err)

	resp, err := env.handler.NodeGroups(env.caller, &externalgrpc.NodeGroupsRequest{})
	require.NoError(t, err)
	assert.Empty(t, resp.NodeGroups)

	_, err = env.handler.NodeGroupIncreaseSize(env.caller, &externalgrpc.NodeGroupIncreaseSizeRequest{Id: "a-auto", Delta: 1})
	require.Equal(t, codes.NotFound, status.Code(err))

	_, err = safe.StateGetByID[*omni.MachineSetScaleRequest](internalCtx(t), env.internal, "a-auto")
	require.True(t, state.IsNotFoundError(err))
}

func TestNodeGroupGetOptions(t *testing.T) {
	t.Parallel()

	env := newTestEnv(t)

	env.createMachineSet(t, "a-default", clusterA, autoAllocation(1, 3))

	tuned := autoAllocation(1, 3)
	tuned.Autoscaling.ScaleDownUnneededTime = durationpb.New(time.Minute)

	env.createMachineSet(t, "a-tuned", clusterA, tuned)

	defaults := &externalgrpc.NodeGroupAutoscalingOptions{
		ScaleDownUtilizationThreshold: 0.5,
		ScaleDownUnneededDuration:     durationpb.New(10 * time.Minute),
		ScaleDownUnreadyDuration:      durationpb.New(20 * time.Minute),
		MaxNodeProvisionDuration:      durationpb.New(15 * time.Minute),
	}

	getOptions := func(id string) *externalgrpc.NodeGroupAutoscalingOptions {
		resp, err := env.handler.NodeGroupGetOptions(env.caller, &externalgrpc.NodeGroupAutoscalingOptionsRequest{Id: id, Defaults: defaults})
		require.NoError(t, err)

		return resp.GetNodeGroupAutoscalingOptions()
	}

	// the cluster autoscaler zeroes every option missing in the response, so the defaults are returned as is
	assert.True(t, proto.Equal(defaults, getOptions("a-default")))

	options := getOptions("a-tuned")
	assert.Equal(t, time.Minute, options.GetScaleDownUnneededDuration().AsDuration())
	assert.Equal(t, 20*time.Minute, options.GetScaleDownUnreadyDuration().AsDuration())
	assert.Equal(t, 15*time.Minute, options.GetMaxNodeProvisionDuration().AsDuration())
	assert.InDelta(t, 0.5, options.GetScaleDownUtilizationThreshold(), 0)

	assert.Equal(t, 10*time.Minute, defaults.GetScaleDownUnneededDuration().AsDuration(), "the request must not be modified")

	_, err := env.handler.NodeGroupGetOptions(env.caller, &externalgrpc.NodeGroupAutoscalingOptionsRequest{Id: "a-tuned"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
