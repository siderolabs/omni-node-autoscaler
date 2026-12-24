# omni-node-autoscaler

Kubernetes [cluster autoscaler](https://github.com/kubernetes/autoscaler/tree/master/cluster-autoscaler) support for
clusters managed by [Omni](https://github.com/siderolabs/omni).

`omni-node-autoscaler` implements the cluster autoscaler
[external gRPC cloud provider](https://github.com/kubernetes/autoscaler/tree/master/cluster-autoscaler/cloudprovider/externalgrpc)
API on top of the Omni resource API.

## How it works

Omni deploys the cluster autoscaler to a cluster which has a worker machine set with autoscaling enabled:

```yaml
kind: Workers
machineClass:
  name: workers
  autoscaling:
    min: 1
    max: 5
    scaleDownUnneededTime: 5m # optional, the cluster autoscaler default is 10m
```

The `omni-node-autoscaler` container runs in the same pod as the cluster autoscaler and serves the external gRPC API
on the loopback address (`127.0.0.1:8086`), so the API is not reachable from the other pods.

- A node group is a worker machine set with the `Auto` machine allocation type.
- An instance is a machine request of that machine set, a node has the provider ID `omni://<machine-request-id>`.
- The scale decisions are written to the `MachineSetScaleRequest` resource of the machine set: the target machine
  count, and the machine requests the cluster autoscaler picked for removal.
  Omni validates the request against the machine set bounds and provisions or deprovisions the machines through
  the infra provider of the machine class.

## Access to Omni

The container talks to the regular Omni API with a cluster service account:

- the cluster autoscaler manifest has an `omni.sidero.dev/v1alpha1` `ServiceAccount` resource with the
  `cluster-autoscaler` role;
- Omni creates a service account which can only access that cluster, and writes the Secret of the same name:
  its `config` key is an omniconfig with the Omni endpoint and the service account key,
  like the talosconfig in the Secret of a Talos service account;
- the Secret is mounted at `/var/run/secrets/omni.sidero.dev`, and loaded with
  [`incluster.Load`](https://pkg.go.dev/github.com/siderolabs/omni/client/pkg/client/incluster);
- the key is rotated by Omni, `omni-node-autoscaler` reads the mounted config again and picks up the new key
  without a restart.

## Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--listen-address` | `127.0.0.1:8086` | the address of the external gRPC API, keep it on the loopback: the API has no authentication |
| `--cluster` | | the ID of the Omni cluster to scale, required |
| `--omniconfig` | `/var/run/secrets/omni.sidero.dev/config` | the Omni config of the cluster service account |
| `--reload-interval` | `30s` | how often the config is checked for a rotated key |
| `--debug` | `false` | enable the debug logs |

## Development

The module depends on the unreleased Omni client, so `go.mod` replaces it with a fork for now.
Drop the replace once the client is released.
To update the fork to the latest commit of the branch:

```shell
go mod edit -replace github.com/siderolabs/omni/client=github.com/Unix4ever/omni/client@support-autoscaling
go mod tidy
```
