"""Build release binaries on one host and install them on others.

A host that runs recorders and strategies can rebuild in place with
`build-release.sh --pull`, but a release build takes every core and several
GB of memory for minutes, which the processes it runs feel as latency. This
plan builds on another host instead, usually a research host, and installs
the binaries on each target host without building there:

1. The build host pulls, builds, and stages the binaries and their commit.
2. The bundle comes back to the machine running this plan, then goes to each
   target host. The hosts never need SSH access to each other.
3. Each target host checks that every binary links against its libraries,
   fast-forwards its checkout to the bundle's commit, and renames each binary
   into `target/release`. A running service keeps its old binary until it is
   restarted, exactly as after a build in place. Nothing is restarted.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import shlex
from typing import Sequence

from algo_trading.deployment.hosts import (
    HostDeployAction,
    HostDeployConfig,
    HostDeployPlan,
    _as_service_user,
    _build_release_command,
    _join_remote_commands_in_dir,
    _ssh_action,
    execute_host_deploy_plan,
    host_config_placeholders,
)
from algo_trading.deployment.services import DeploymentConfig

DEFAULT_LOCAL_BUNDLE = "/tmp/algo-mm-release.tar.gz"
# Under the checkout's target/, so the service user owns them and a staged
# binary renames into target/release on the same filesystem.
STAGE_DIR = "target/ship-release"
BUNDLE_FILE = "target/ship-release.tar.gz"
INCOMING_DIR = "target/ship-incoming"
REMOTE_UPLOAD = "/tmp/algo-mm-release.tar.gz"


def build_release_ship_plan(
    *,
    build_host: HostDeployConfig,
    target_hosts: Sequence[HostDeployConfig],
    services_config: DeploymentConfig,
    local_bundle: str = DEFAULT_LOCAL_BUNDLE,
) -> HostDeployPlan:
    if not target_hosts:
        raise ValueError("at least one target host is required")
    build_repo = _repo_path(build_host, services_config)
    actions = [
        _ssh_action(
            build_host,
            "build and stage release binaries",
            _build_release_command(
                services_config,
                build_repo,
                build_host.rust_toolchain,
                ("--pull", "--stage", f"{build_repo}/{STAGE_DIR}"),
            )
            + " && "
            + _as_service_user(
                services_config,
                _join_remote_commands_in_dir(
                    shlex.quote(build_repo),
                    [f"tar -czf {BUNDLE_FILE} -C {STAGE_DIR} COMMIT bin"],
                ),
            ),
        ),
        HostDeployAction(
            kind="download",
            description="download release bundle",
            argv=tuple(
                _scp_argv(
                    build_host,
                    f"{build_host.ssh_target}:{build_repo}/{BUNDLE_FILE}",
                    local_bundle,
                )
            ),
        ),
    ]
    for host in target_hosts:
        actions.append(
            HostDeployAction(
                kind="upload",
                description=f"upload release bundle to {host.host}",
                argv=tuple(
                    _scp_argv(host, local_bundle, f"{host.ssh_target}:{REMOTE_UPLOAD}")
                ),
            )
        )
        actions.append(
            _ssh_action(
                host,
                f"install release binaries on {host.host}",
                _install_bundle_command(host, services_config),
            )
        )
    return HostDeployPlan(actions=tuple(actions))


def install_bundle_script(branch: str, upload: str = REMOTE_UPLOAD) -> str:
    """The service user's commands that install an uploaded bundle.

    `branch` is the target host's configured branch: the bundle's commit must
    already be on it at origin, so a build host left on another branch cannot
    move this host off it. Every check runs before the checkout or
    `target/release` changes, so a refused bundle leaves the host as it was.
    """
    incoming = INCOMING_DIR
    branch_q = shlex.quote(branch)
    remote_branch_q = shlex.quote(f"origin/{branch}")
    return "\n".join(
        [
            "set -eu",
            f"rm -rf {incoming}",
            f"mkdir -p {incoming} target/release",
            f"tar -xzf {shlex.quote(upload)} -C {incoming}",
            f'commit=$(cat {incoming}/COMMIT)',
            # A binary built against a newer glibc than this host has fails
            # only when its service next starts.
            f"for exe in {incoming}/bin/*; do",
            '  missing=$(ldd "$exe" 2>&1 | grep "not found" || true)',
            '  if [ -n "$missing" ]; then',
            '    echo "ship-release: $(basename "$exe") cannot run on this host:" >&2',
            '    echo "$missing" >&2',
            "    exit 1",
            "  fi",
            "done",
            # The checkout must match the binaries, for the scripts and
            # configs services read beside them, and stay on its branch: the
            # bundle's commit must already be on that branch at origin.
            # Fast-forward only: a checkout ahead of the bundle or diverged
            # from it is refused.
            "git fetch --quiet origin",
            f'if [ "$(git symbolic-ref -q --short HEAD)" != {branch_q} ]; then',
            f'  echo "ship-release: checkout is not on branch "{branch_q} >&2',
            "  exit 1",
            "fi",
            f'if ! git merge-base --is-ancestor "$commit" {remote_branch_q}; then',
            f'  echo "ship-release: bundle commit $commit is not on "{remote_branch_q} >&2',
            "  exit 1",
            "fi",
            'git merge --ff-only --quiet "$commit"',
            'if [ "$(git rev-parse HEAD)" != "$commit" ]; then',
            '  echo "ship-release: checkout is at $(git rev-parse --short HEAD), ahead of the bundle\'s $commit" >&2',
            "  exit 1",
            "fi",
            # A rename replaces each binary under a new inode, so a running
            # service keeps the binary it started from.
            f"for exe in {incoming}/bin/*; do",
            '  mv -f "$exe" target/release/',
            "done",
            f"rm -rf {incoming}",
            'echo "installed release binaries for $(git log -1 --format=\'%h %s\')"',
        ]
    )


def _install_bundle_command(
    host: HostDeployConfig, services_config: DeploymentConfig
) -> str:
    repo = shlex.quote(_repo_path(host, services_config))
    install = _as_service_user(
        services_config, f"cd {repo} && {install_bundle_script(host.branch)}"
    )
    # The SSH user uploaded it, so can remove it, whether or not the install
    # succeeded; the command keeps the install's exit status.
    return f"{install}; status=$?; rm -f {REMOTE_UPLOAD}; exit $status"


def _repo_path(host: HostDeployConfig, services_config: DeploymentConfig) -> str:
    return host.repo_path or services_config.repo_path


def _scp_argv(host: HostDeployConfig, source: str, dest: str) -> list[str]:
    argv = ["scp", *host.ssh_args]
    if host.ssh_port != 22:
        argv.extend(["-P", str(host.ssh_port)])
    argv.extend([source, dest])
    return argv


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="ship-release",
        description=(
            "Build release binaries on one host and install them on others, "
            "without restarting anything. Prints the plan unless --execute."
        ),
    )
    parser.add_argument(
        "--build-host-config", required=True, help="host deployment JSON of the host that builds"
    )
    parser.add_argument(
        "--host-config",
        required=True,
        action="append",
        help="host deployment JSON of a host to install on; repeat for several",
    )
    parser.add_argument("--services-config", required=True, help="production services JSON")
    parser.add_argument(
        "--local-bundle",
        default=DEFAULT_LOCAL_BUNDLE,
        help=f"where the bundle is kept between hosts (default {DEFAULT_LOCAL_BUNDLE})",
    )
    parser.add_argument("--execute", action="store_true", help="run the SSH/SCP plan")
    args = parser.parse_args(argv)

    paths = [args.build_host_config, *args.host_config]
    configs = [HostDeployConfig.from_file(path) for path in paths]
    for path, config in zip(paths, configs):
        placeholders = host_config_placeholders(config)
        if placeholders:
            parser.error(f"{path} still has example values; set " + "; ".join(placeholders))
    plan = build_release_ship_plan(
        build_host=configs[0],
        target_hosts=configs[1:],
        services_config=DeploymentConfig.from_file(args.services_config),
        local_bundle=args.local_bundle,
    )
    if args.execute:
        results = execute_host_deploy_plan(plan)
        print(json.dumps({"completed_actions": len(results)}, indent=2))
        return 0
    print(json.dumps(plan.to_dict(), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
