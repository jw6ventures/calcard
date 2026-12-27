# Multi-replica evaluation

Scripts that test CalCard with three replicas on one PostgreSQL 16 database.
This branch was cut from `develop` at `abf3feb`. It exists to make the runs
repeatable and is not for merging: it removes the chart's replica guard.

Changes to the product on this branch:

- `jw6-go-utils` v1.1.0, with `AssumePostgres` set for the `calcard-postgres` driver.
- The chart accepts `replicaCount` above 1. `TestHelmChartRefusesConcurrentMigrators` fails as a result.

## Run it

Needs docker, kind, kubectl, helm, git and openssl, and ports 80 and 443 free on the docker host.

```
evaluation/ha/setup.sh       # images, a kind cluster (one control plane, three workers), ingress-nginx, fixtures
```

If docker runs on another machine, set `API_ADDRESS` to its IP address. Run
the scripts one at a time: they share one release.

The scripts act only on the kind cluster named `calcard-ha` (`CLUSTER` changes
the name). They ask kind for its credentials on every run, stop if it doesn't
exist, and neither use nor change your kubeconfig or current context. To use
kubectl yourself, pass `--kubeconfig evaluation/ha/.kubeconfig-calcard-ha`.
`selftest.sh` checks this, and that a failed image build stops `setup.sh`,
with stand-ins for docker, kind, kubectl and helm.

| Test | Command |
|---|---|
| TEST-1 | `test01-first-start.sh` |
| TEST-2 | `IMAGE_TAG=eval test02-upgrade.sh`, then `IMAGE_TAG=eval-migfix test02-upgrade.sh` |
| TEST-3 | `test03-migrator-killed.sh` |
| TEST-4 | `run-client.sh spread` |
| TEST-5 | `run-client.sh race -seconds 20` |
| TEST-6 | `run-client.sh revoke` |
| TEST-7 | `test07-pod-failure.sh` |
| TEST-8 | `test08-drain-restart.sh` (repeat it: whether a drain loses requests varies from run to run; `PRESTOP=1` patches in a `preStop` sleep), and `test08b-node-loss.sh` for a node that vanishes undrained |
| TEST-9 | `test09-upgrade-outage.sh` |
| TEST-10 | `test10-limits.sh` |

Two checks need only docker and Go, with `DOCKER_ADDRESS` set if docker runs on another machine:

- `upgrade-matrix.sh`: which released schemas v1.1.0 can upgrade, with three variants of the migration files.
- `lock-wait.sh`: how long a replica waits for the startup lock (takes 2 minutes).

TEST-2, 3 and 9 leave the database upgraded. Before TEST-4 to TEST-8 and
TEST-10, start from an empty one: `(. evaluation/ha/lib.sh; reset)`.

`kind delete cluster --name calcard-ha` removes everything.

## Test-only differences

- **`calcard:eval-migfix`** is `calcard:eval` with the `UPDATE application SET value = …`
  line removed from each migration file. v1.1.0 refuses the files as they are,
  so without this no upgrade scenario gets past the first migration.
- **Rate limits are off** except in TEST-10, because all traffic comes from one address.
- **PostgreSQL runs on the control plane** with ephemeral storage, so TEST-8 can drain every worker.
- **The client calls replicas directly** by pod IP when a scenario needs a
  particular one, sending the `X-Forwarded-Proto` header the ingress would send.
- **TEST-9 traffic also meets v1.2.0's fixed rate limit**, which accounts for its 429 answers.
