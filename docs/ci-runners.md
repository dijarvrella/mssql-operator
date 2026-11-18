# Where CI runs

`dijarvrella/mssql-operator` is the source repository and keeps the pull requests. CI runs in
the fork `squiderp/mssql-operator`, on Squiderp's own self-hosted runners. Those are organisation
runners (runner group `squiderp-ci`), and organisation runners cannot serve a personal repository.

## The two variables

The workflows choose their runner from two repository variables:

| Variable | Value in the fork | Used by |
|---|---|---|
| `CI_DOCKER_RUNNER` | `squiderp-docker` (1 CPU, 6-8 Gi, Docker-in-Docker sidecar at `unix:///var/run/docker.sock`) | ci.yml (check, image-build), image.yml; sql-integration.yml (build, sql) once PR #17 lands |
| `CI_LIGHT_RUNNER` | `squiderp-light` (250m, 0.5-1 Gi, no Docker) | sql-integration.yml (gate, unlabel), once PR #17 lands |

**Unset variables mean GitHub-hosted `ubuntu-24.04`.** That is what runs in the personal
repository.

On a self-hosted runner a step installs what the runner image (`ghcr.io/actions/actions-runner`)
lacks. No job depends on state left by an earlier job on the same runner.

## Running a work branch

Push the branch to the fork, then start ci.yml on it:

```
git remote add squiderp https://github.com/squiderp/mssql-operator.git   # once
git push squiderp <branch>
gh workflow run ci.yml --repo squiderp/mssql-operator --ref <branch>
gh run list --repo squiderp/mssql-operator --workflow ci.yml --branch <branch>
```

A draft pull request inside the fork also starts ci.yml on the branch.

image.yml runs on every push to the fork's main and pushes `ghcr.io/squiderp/mssql-operator`.

## Test parts that never run on the cluster runners

In sql-integration.yml (PR #17 and #28), the parts marked `"host": true` need the `br_netfilter` kernel module and
host iptables rules (sudo):

- partition
- partition-repeat

They refuse a self-hosted runner. Run them with `CI_DOCKER_RUNNER` unset, on GitHub-hosted
runners.

The e2e suite (kind) needs a cluster and is not part of ci.yml.

## What a job on these runners can reach

The squiderp-docker runner is a pod with a **privileged** Docker sidecar on a CI node shared with
the OMS, OMSWeb and OMSAndroid build runners.

What a job can reach:

- **The node.** A privileged sidecar can reach the node, so whoever can push a workflow to the fork
  (two people today) can reach it too.
- **In-cluster services.** The runner namespace has no egress NetworkPolicy, so a job can open
  connections to services in the cluster.
- **Not the SQL tier.** The SQL tier's NetworkPolicy admits only its listed namespaces, and the
  runner namespace is not one of them.

Resource limits:

- The sidecar and the work volume have no storage limit. The nodes have about 77 GiB of ephemeral
  disk, shared by every job on them.
- sql-integration.yml therefore guards each part. It refuses to start when the job's Docker storage
  has less free space than the part's declared need plus 10 GiB.
- At the end of each job it runs `docker system prune -af --volumes` on the job's own engine.
- It caps every SQL Server container at 2304 MB and one CPU, and runs at most two parts at once.

Rules for this repository:

- **No host access.** No test or script may start a container with `--privileged`, a host mount
  (`-v /...`, `--mount type=bind`), the host network or the host PID namespace.
  `TestNoHostAccessFlags` in internal/sqltest checks the workflows, the harness, the sqlserver tests
  and the scripts on every CI run, and fails when it finds one.
- **No sudo on the node.** `sudo` is used only inside the runner container, to install missing
  tools.
- **No kernel modules or host iptables.** Parts that need a kernel module or host iptables rules
  (`"host": true`) refuse to run on these runners.

Hardening the runner sets themselves (privileged mode, storage limits, egress policy, who can push
to the fork) is the owner's decision. It is not part of this repository.
