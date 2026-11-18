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
