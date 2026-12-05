---
type: gotcha
title: Docker Desktop socket bind needs docker run -v, not mounts
description: "devcontainer mounts fails with 'bind source path does not exist: /socket_mnt' for SSH_AUTH_SOCK on Docker Desktop for Mac; forward the agent socket with runArgs -v, because only -v reaches it."
tags: [devcontainer, docker, ssh-agent, portability]
generated: {by: okf-wiki/unknown, at: 2026-12-02T23:31:50Z}
verified:
  - {by: okf-wiki/claude-haiku-5-5, at: 2026-11-18T12:00:00Z, commit: 05114f7}
  - {by: okf-wiki/unknown, at: 2026-11-18T18:25:54Z, commit: 05114f7050bc}
  - {by: okf-wiki/unknown, at: 2026-12-02T23:31:50Z, commit: 64a390cebd3b}
sources:
  - {id: s1, resource: .devcontainer/devcontainer.json, title: Forward the host SSH agent with -v so Docker Desktop for Mac can start the container}
  - {id: s2, resource: "host repro on Docker Desktop 4.99.0 (engine 29.9.3), devcontainer CLI 0.90.0, macOS arm64, 2026-11-18", title: docker run --mount vs -v with SSH_AUTH_SOCK (session repro)}
  - {id: s3, resource: .devcontainer/post-start.sh, title: Chown the forwarded agent socket only when it is root-owned}
  - {id: s4, resource: "commit 21e46bde3678cf98e3db8d654188a8845d1f70c8, fix(devcontainer): chown the SSH agent socket only when root-owned", title: Native Linux repro showed the not-writable guard re-owned the host socket}
---

# Docker Desktop socket bind needs docker run -v, not mounts

## Symptom

`devcontainer up` fails when the agent socket is a `"mounts"` entry: `bind source path does not
exist: /socket_mnt/<host path>`[^s2].

## What fails

A `devcontainer.json` `mounts` entry becomes `--mount type=bind`. Docker Desktop for Mac forwards a
host Unix socket only through `docker run -v`, so the bind fails[^s2]. Even when the container
starts, the forwarded socket arrives `root:root 0660` on every start, so `ssh-add` reports
"Error connecting to agent: Permission denied" as user `vscode`[^s2].

## What works

Forward the socket with `-v` in `runArgs`, and have `post-start.sh` chown it when it is
root-owned (uid 0), which is how Docker Desktop presents it[^s1][^s3]. Do not use a "not writable"
test: on a native Linux engine the socket is the host's own, and chowning it breaks the host's
agent (`ssh-add -l` went from rc=0 to rc=2 in a repro)[^s4]. `ssh-add -l` then lists the key and
`ssh -T git@github.com` authenticates[^s2].

## Why

Docker Desktop's `/run/host-services/ssh-auth.sock` forwards the macOS launchd agent, not a
shell-started `ssh-agent -s`; it reported "The agent has no identities" here[^s2]. Keep the host
source as `${localEnv:SSH_AUTH_SOCK}` with `-v`, but reference `/ssh-agent.sock` inside the
container, not `$SSH_AUTH_SOCK`: VS Code points that variable at its own socket[^s4]. Do not move
the bind back into `"mounts"`.

## Verify

- `.devcontainer/devcontainer.json` :: `"runArgs": ["-v", "${localEnv:SSH_AUTH_SOCK:/dev/null}:/ssh-agent.sock"]`
- `.devcontainer/post-start.sh` :: `stat -c %u`
