// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package main provides the entrypoint for the omni-node-autoscaler binary.
//
// omni-node-autoscaler runs next to the Kubernetes cluster autoscaler in the same pod and serves the cluster autoscaler
// external gRPC cloud provider API. It works with Omni through the regular resource API, using the key of a cluster
// service account which can only scale its cluster. Omni writes the key to the Secret mounted to the container
// and rotates it, the new key is picked up without a restart.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/siderolabs/omni/client/pkg/client"
	"github.com/siderolabs/omni/client/pkg/client/incluster"
	"github.com/siderolabs/omni/client/pkg/panichandler"
	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/siderolabs/omni-node-autoscaler/internal/cloudprovider"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "omni-node-autoscaler: %s\n", err)

		os.Exit(1)
	}
}

func run() error {
	var (
		listenAddress  string
		configPath     string
		clusterID      string
		debug          bool
		reloadInterval time.Duration
	)

	flag.StringVar(&listenAddress, "listen-address", "127.0.0.1:8086",
		"the address of the cluster autoscaler external gRPC cloud provider API, keep it on the loopback: the API has no authentication")

	flag.StringVar(&clusterID, "cluster", "", "the ID of the Omni cluster to scale (required)")

	flag.StringVar(&configPath, "omniconfig", incluster.DefaultPath,
		"the Omni config of the cluster service account, from the mounted Secret which Omni writes for it")
	flag.DurationVar(&reloadInterval, "reload-interval", 30*time.Second, "how often the config is checked for a rotated key")

	flag.BoolVar(&debug, "debug", false, "enable the debug logs")

	flag.Parse()

	if clusterID == "" {
		return errors.New("the --cluster flag is required")
	}

	loggerConfig := zap.NewProductionConfig()
	if debug {
		loggerConfig.Level.SetLevel(zap.DebugLevel)
	}

	logger, err := loggerConfig.Build()
	if err != nil {
		return fmt.Errorf("failed to create the logger: %w", err)
	}

	defer logger.Sync() //nolint:errcheck

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	secret, err := waitSecret(ctx, configPath, logger)
	if err != nil {
		return err
	}

	omniClient, err := connect(secret)
	if err != nil {
		return err
	}

	logger.Info("connected to Omni", zap.String("endpoint", secret.Endpoint), zap.String("cluster", clusterID))

	handler := cloudprovider.NewHandler(omniClient.Omni().State(), clusterID, logger)
	server := cloudprovider.NewServer(handler, logger)

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", listenAddress)
	if err != nil {
		return fmt.Errorf("failed to listen on %q: %w", listenAddress, err)
	}

	eg, ctx := panichandler.ErrGroupWithContext(ctx)

	eg.Go(func() error {
		logger.Info("serving the cluster autoscaler API", zap.String("address", listenAddress))

		return server.Serve(listener)
	})

	eg.Go(func() error {
		serverGracefulStop(server, ctx, logger)

		return nil
	})

	eg.Go(func() error {
		return watchSecret(ctx, configPath, reloadInterval, secret, omniClient, handler, logger)
	})

	if err = eg.Wait(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}

	return nil
}

func serverGracefulStop(server *grpc.Server, ctx context.Context, logger *zap.Logger) {
	<-ctx.Done()

	stopped := make(chan struct{})

	shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	panichandler.Go(func() {
		server.GracefulStop()
		close(stopped)
	}, logger)

	select {
	case <-shutdownCtx.Done():
		server.Stop()
	case <-stopped:
		server.Stop()
	}
}

// waitSecret waits for the config: the pod starts once Omni has written the Secret, but the config may be
// incomplete if it was edited by hand.
func waitSecret(ctx context.Context, path string, logger *zap.Logger) (incluster.Config, error) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		secret, err := incluster.Load(incluster.WithPath(path))
		if err == nil {
			return secret, nil
		}

		logger.Warn("the service account secret is not ready", zap.Error(err))

		select {
		case <-ctx.Done():
			return incluster.Config{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

// watchSecret reconnects to Omni when the Secret changes, the key is rotated by Omni.
//
// The kubelet updates a mounted Secret by swapping a symlink, so polling the files is reliable,
// unlike watching them.
func watchSecret(ctx context.Context, path string, interval time.Duration, current incluster.Config, omniClient *client.Client,
	handler *cloudprovider.Handler, logger *zap.Logger,
) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	defer func() {
		if err := omniClient.Close(); err != nil {
			logger.Warn("failed to close the Omni client", zap.Error(err))
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}

		secret, err := incluster.Load(incluster.WithPath(path))
		if err != nil {
			logger.Warn("failed to read the service account secret, keeping the current key", zap.Error(err))

			continue
		}

		if secret == current {
			continue
		}

		newClient, err := connect(secret)
		if err != nil {
			logger.Warn("failed to connect with the new service account key, keeping the current key", zap.Error(err))

			continue
		}

		handler.SetState(newClient.Omni().State())

		// the calls in flight finish with the old client, the old key stays valid until the next rotation
		oldClient := omniClient

		time.AfterFunc(time.Minute, func() {
			if closeErr := oldClient.Close(); closeErr != nil {
				logger.Warn("failed to close the old Omni client", zap.Error(closeErr))
			}
		})

		omniClient, current = newClient, secret

		logger.Info("reloaded the service account key", zap.String("endpoint", secret.Endpoint))
	}
}

func connect(secret incluster.Config) (*client.Client, error) {
	omniClient, err := client.NewInCluster(secret)
	if err != nil {
		return nil, fmt.Errorf("failed to create the Omni client for %q: %w", secret.Endpoint, err)
	}

	return omniClient, nil
}
