// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package cloudprovider implements the Kubernetes cluster autoscaler external gRPC cloud provider API.
//
// It runs in the omni-node-autoscaler container next to the cluster autoscaler which Omni deploys to a cluster.
// It works with Omni through the regular resource API, with a service account which has the cluster-autoscaler
// role in that cluster only: it can read the cluster and its machines and write the MachineSetScaleRequest resources.
//
// A node group is a worker machine set with the Auto machine allocation type, an instance is a machine request
// of that machine set. The cluster autoscaler decisions are stored in the MachineSetScaleRequest resources.
package cloudprovider

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/cosi-project/runtime/pkg/resource"
	"github.com/cosi-project/runtime/pkg/state"
	"github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/logging"
	grpc_recovery "github.com/grpc-ecosystem/go-grpc-middleware/v2/interceptors/recovery"
	"github.com/siderolabs/omni/client/pkg/omni/resources/omni"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	externalgrpc "k8s.io/autoscaler/cluster-autoscaler/cloudprovider/externalgrpc/protos"
)

// ProviderIDPrefix is the prefix of the Kubernetes node provider ID of the machines created from machine requests.
//
// The provider ID is omni://<machine-request-id>.
const ProviderIDPrefix = omni.AutoscalerProviderIDPrefix

// Handler implements the cluster autoscaler external gRPC cloud provider API.
type Handler struct {
	externalgrpc.UnimplementedCloudProviderServer

	st        atomic.Pointer[stateHolder]
	logger    *zap.Logger
	clusterID string
}

type stateHolder struct {
	state.State
}

// NewHandler creates a new Handler for the cluster.
func NewHandler(st state.State, clusterID string, logger *zap.Logger) *Handler {
	h := &Handler{
		logger:    logger,
		clusterID: clusterID,
	}

	h.SetState(st)

	return h
}

// SetState replaces the state, e.g., when the service account key is rotated.
func (h *Handler) SetState(st state.State) {
	h.st.Store(&stateHolder{State: st})
}

func (h *Handler) state() state.State { //nolint:ireturn
	return h.st.Load().State
}

// NewServer creates the gRPC server for the cluster autoscaler API.
//
// The cluster autoscaler calls the API every few seconds, so the successful calls are logged at the debug level only.
func NewServer(handler *Handler, logger *zap.Logger) *grpc.Server {
	server := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			logging.UnaryServerInterceptor(interceptorLogger(logger),
				logging.WithLogOnEvents(logging.FinishCall),
				logging.WithLevels(func(code codes.Code) logging.Level {
					if code == codes.OK {
						return logging.LevelDebug
					}

					return logging.LevelWarn
				}),
			),
			grpc_recovery.UnaryServerInterceptor(grpc_recovery.WithRecoveryHandlerContext(func(_ context.Context, p any) error {
				logger.Error("gRPC handler panicked", zap.Any("panic", p), zap.Stack("stack"))

				return status.Errorf(codes.Internal, "internal error: %v", p)
			})),
		),
	)

	externalgrpc.RegisterCloudProviderServer(server, handler)

	return server
}

func interceptorLogger(logger *zap.Logger) logging.Logger {
	return logging.LoggerFunc(func(_ context.Context, level logging.Level, msg string, fields ...any) {
		zapFields := make([]zap.Field, 0, len(fields)/2)

		for i := 0; i+1 < len(fields); i += 2 {
			zapFields = append(zapFields, zap.Any(fmt.Sprint(fields[i]), fields[i+1]))
		}

		switch level {
		case logging.LevelDebug:
			logger.Debug(msg, zapFields...)
		case logging.LevelInfo:
			logger.Info(msg, zapFields...)
		case logging.LevelWarn:
			logger.Warn(msg, zapFields...)
		case logging.LevelError:
			logger.Error(msg, zapFields...)
		default:
			logger.Info(msg, zapFields...)
		}
	})
}

func (h *Handler) inCluster(terms ...resource.LabelQueryOption) state.ListOption {
	return state.WithLabelQuery(append([]resource.LabelQueryOption{resource.LabelEqual(omni.LabelCluster, h.clusterID)}, terms...)...)
}
