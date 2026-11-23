from __future__ import annotations

import argparse
from dataclasses import dataclass
import ipaddress
import json
from pathlib import Path
import shlex
import subprocess
from typing import Any, Callable

from algo_trading.deployment import segment_compaction
from algo_trading.deployment.cpu_weights import DROPIN_FILE_NAME, DROPINS
from algo_trading.deployment.market_stats_job import (
    MARKET_STATS_TIMER,
    install_market_stats_job_commands,
    retire_market_stats_job_command,
)
from algo_trading.deployment.services import DeploymentConfig
from algo_trading._subprocess import run_checked as _run_checked
from algo_trading._config import optional_str as _optional_str

JsonObject = dict[str, Any]
Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]
DEFAULT_REMOTE_SERVICES_CONFIG = "/etc/algo-mm/production-services.json"
DEFAULT_REMOTE_RCLONE_CONFIG = "/etc/algo-mm/rclone.conf"
DEFAULT_BUNDLE_DIR = "/tmp/algo-mm-production-services"
DEFAULT_RUST_TOOLCHAIN = "1.95.0"
# Builds the release binaries services run; see the script for why it refuses root.
BUILD_RELEASE_SCRIPT = "scripts/deployment/build-release.sh"
DEFAULT_PACKAGES = (
    "build-essential",
    "ca-certificates",
    "clang",
    "curl",
    "git",
    "libssl-dev",
    "nats-server",
    "pkg-config",
    "postgresql-client",
    "python3",
    "rclone",
    "sudo",
)

NATS_SERVER_CONF_PATH = "/etc/nats-server.conf"
# Recorders, strategy processes, and LiveViewer reach NATS on this address.
# max_payload matches production; the package default is 1 MB. The local
# monitoring endpoint names every connection and its pending bytes; see
# docs/operations/nats-server.md.
NATS_SERVER_CONF = (
    "host: 127.0.0.1\nport: 4222\nmax_payload: 8MB\nhttp: 127.0.0.1:8222\n"
)
# Two threads stop the server holding a subscriber's data for as long as
# recorders publish a burst; see docs/operations/nats-server.md.
NATS_SERVER_DROPIN_PATH = "/etc/systemd/system/nats-server.service.d/gomaxprocs.conf"
NATS_SERVER_DROPIN = "[Service]\nEnvironment=GOMAXPROCS=2\n"


@dataclass(frozen=True)
class HostDeployConfig:
    host: str
    ssh_user: str = "root"
    ssh_port: int = 22
    ssh_args: tuple[str, ...] = ()
    become: str | None = None
    repo_url: str | None = None
    branch: str = "main"
    git_ssh_command: str | None = None
    repo_path: str | None = None
    local_services_config_path: str | None = None
    remote_services_config_path: str = DEFAULT_REMOTE_SERVICES_CONFIG
    local_rclone_config_path: str | None = None
    remote_rclone_config_path: str = DEFAULT_REMOTE_RCLONE_CONFIG
    bundle_dir: str = DEFAULT_BUNDLE_DIR
    rust_toolchain: str = DEFAULT_RUST_TOOLCHAIN
    bootstrap: bool = True
    build_release: bool = True
    enable_recorders: bool = True
    # False sets up a research host: the checkout, toolchain, rclone config,
    # and release build, but no NATS server, services config, or systemd units.
    install_services: bool = True
    # Whether this host runs the hourly market stats job, when the services
    # config enables it. Unset, a host runs it where it installs services. A
    # research host that runs it fetches each day from object storage.
    market_stats_job: bool | None = None
    package_names: tuple[str, ...] = DEFAULT_PACKAGES

    @classmethod
    def from_file(cls, path: str | Path) -> "HostDeployConfig":
        with Path(path).open(encoding="utf-8") as handle:
            return cls.from_dict(json.load(handle), base_dir=Path(path).resolve().parent)

    @classmethod
    def from_dict(
        cls,
        data: JsonObject,
        *,
        base_dir: Path | None = None,
    ) -> "HostDeployConfig":
        if not isinstance(data, dict):
            raise ValueError("host deploy config must be a JSON object")
        host = data.get("host")
        if not isinstance(host, str) or not host:
            raise ValueError("host is required")
        if "enable_capture_services" in data:
            raise ValueError("enable_capture_services was renamed to enable_recorders")

        base_dir = base_dir or Path.cwd()
        return cls(
            host=host,
            ssh_user=str(data.get("ssh_user", "root")),
            ssh_port=int(data.get("ssh_port", 22)),
            ssh_args=tuple(str(arg) for arg in data.get("ssh_args", [])),
            become=_optional_str(data.get("become")),
            repo_url=_optional_str(data.get("repo_url")),
            branch=str(data.get("branch", "main")),
            git_ssh_command=_optional_str(data.get("git_ssh_command")),
            repo_path=_optional_str(data.get("repo_path")),
            local_services_config_path=_optional_path_str(
                data.get("local_services_config_path"),
                base_dir=base_dir,
            ),
            remote_services_config_path=str(
                data.get("remote_services_config_path", DEFAULT_REMOTE_SERVICES_CONFIG)
            ),
            local_rclone_config_path=_optional_path_str(
                data.get("local_rclone_config_path"),
                base_dir=base_dir,
            ),
            remote_rclone_config_path=str(
                data.get("remote_rclone_config_path", DEFAULT_REMOTE_RCLONE_CONFIG)
            ),
            bundle_dir=str(data.get("bundle_dir", DEFAULT_BUNDLE_DIR)),
            rust_toolchain=str(data.get("rust_toolchain", DEFAULT_RUST_TOOLCHAIN)),
            bootstrap=bool(data.get("bootstrap", True)),
            build_release=bool(data.get("build_release", True)),
            enable_recorders=bool(data.get("enable_recorders", True)),
            install_services=bool(data.get("install_services", True)),
            market_stats_job=(
                None
                if data.get("market_stats_job") is None
                else bool(data["market_stats_job"])
            ),
            package_names=tuple(
                str(package)
                for package in data.get("package_names", list(DEFAULT_PACKAGES))
            ),
        )

    @property
    def runs_market_stats_job(self) -> bool:
        if self.market_stats_job is None:
            return self.install_services
        return self.market_stats_job

    @property
    def ssh_target(self) -> str:
        return f"{self.ssh_user}@{self.host}" if self.ssh_user else self.host

    def become_prefix(self) -> str:
        if self.become is not None:
            return f"{self.become} " if self.become else ""
        return "" if self.ssh_user == "root" else "sudo "


@dataclass(frozen=True)
class HostDeployAction:
    kind: str
    description: str
    argv: tuple[str, ...]

    def to_dict(self) -> JsonObject:
        return {
            "kind": self.kind,
            "description": self.description,
            "argv": list(self.argv),
        }


@dataclass(frozen=True)
class HostDeployPlan:
    actions: tuple[HostDeployAction, ...]

    def to_dict(self) -> JsonObject:
        return {"actions": [action.to_dict() for action in self.actions]}


def build_host_deploy_plan(
    *,
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    services_config_path: str | Path | None = None,
) -> HostDeployPlan:
    repo_path = host_config.repo_path or services_config.repo_path
    local_services_config = (
        str(services_config_path)
        if services_config_path is not None
        else host_config.local_services_config_path
    )
    if local_services_config is None:
        raise ValueError("services_config_path or local_services_config_path is required")

    stats_only = (
        not host_config.install_services and host_config.runs_market_stats_job
    )
    if stats_only and not services_config.market_stats_job.enabled:
        raise ValueError(
            "market_stats_job is set on the host, but the services config "
            "does not enable market_stats_job"
        )

    actions: list[HostDeployAction] = []
    if host_config.bootstrap:
        actions.append(
            _ssh_action(
                host_config,
                "bootstrap host packages and directories",
                _bootstrap_command(host_config, services_config, repo_path),
            )
        )

    if host_config.repo_url:
        actions.append(
            _ssh_action(
                host_config,
                "checkout algo-mm repository",
                _repo_checkout_command(host_config, services_config, repo_path),
            )
        )

    if host_config.install_services or stats_only:
        actions.append(
            _upload_action(
                host_config,
                "upload production services config",
                local_services_config,
                "/tmp/algo-mm-production-services.json",
            )
        )
        actions.append(
            _ssh_action(
                host_config,
                "install production services config",
                _install_file_command(
                    host_config,
                    "/tmp/algo-mm-production-services.json",
                    host_config.remote_services_config_path,
                    mode="0640",
                    owner="root",
                    group=services_config.group,
                ),
            )
        )

    if host_config.local_rclone_config_path:
        actions.append(
            _upload_action(
                host_config,
                "upload rclone config",
                host_config.local_rclone_config_path,
                "/tmp/algo-mm-rclone.conf",
            )
        )
        actions.append(
            _ssh_action(
                host_config,
                "install rclone config",
                _install_file_command(
                    host_config,
                    "/tmp/algo-mm-rclone.conf",
                    host_config.remote_rclone_config_path,
                    mode="0640",
                    owner="root",
                    group=services_config.group,
                ),
            )
        )

    if host_config.build_release:
        actions.append(
            _ssh_action(
                host_config,
                "build release binaries",
                _build_release_command(
                    services_config, repo_path, host_config.rust_toolchain
                ),
            )
        )

    if host_config.install_services:
        actions.append(
            _ssh_action(
                host_config,
                "generate and install systemd services",
                _install_services_command(host_config, services_config, repo_path),
            )
        )
    elif stats_only:
        actions.append(
            _ssh_action(
                host_config,
                "install hourly market stats job",
                _install_market_stats_job_command(host_config, services_config, repo_path),
            )
        )

    return HostDeployPlan(actions=tuple(actions))


# The documentation ranges (RFC 5737) the example configs use for `host`.
_DOCUMENTATION_NETWORKS = tuple(
    ipaddress.ip_network(network)
    for network in ("192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24")
)


def host_config_placeholders(host_config: HostDeployConfig) -> list[str]:
    """Return each value still copied from a `deploy/*-host.json.example`.

    A run with them fails partway through (the checkout) or, worse, succeeds
    with placeholder rclone credentials that only break later jobs.
    """
    found = []
    try:
        address = ipaddress.ip_address(host_config.host)
    except ValueError:
        address = None
    if address is not None and any(address in net for net in _DOCUMENTATION_NETWORKS):
        found.append(f"host ({host_config.host} is a documentation address)")
    if host_config.repo_url and "your-org" in host_config.repo_url:
        found.append(f"repo_url ({host_config.repo_url})")
    rclone = host_config.local_rclone_config_path
    if rclone and rclone.endswith(".example"):
        found.append(f"local_rclone_config_path ({rclone})")
    return found


def execute_host_deploy_plan(
    plan: HostDeployPlan,
    *,
    runner: Runner | None = None,
) -> list[subprocess.CompletedProcess[str]]:
    runner = runner or _run_checked
    results: list[subprocess.CompletedProcess[str]] = []
    for action in plan.actions:
        results.append(runner(list(action.argv)))
    return results


def main(argv: list[str] | None = None) -> int:
    parser = _arg_parser()
    args = parser.parse_args(argv)
    host_config = HostDeployConfig.from_file(args.host_config)
    placeholders = host_config_placeholders(host_config)
    if placeholders:
        parser.error(
            f"{args.host_config} still has example values; set "
            + "; ".join(placeholders)
        )
    services_config = DeploymentConfig.from_file(args.services_config)
    plan = build_host_deploy_plan(
        host_config=host_config,
        services_config=services_config,
        services_config_path=args.services_config,
    )
    if args.execute:
        results = execute_host_deploy_plan(plan)
        print(json.dumps({"completed_actions": len(results)}, indent=2))
        return 0
    print(json.dumps(plan.to_dict(), indent=2))
    return 0


def _bootstrap_command(
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    repo_path: str,
) -> str:
    become = host_config.become_prefix()
    env_become = f"{become}env " if become else "env "
    # A research host runs no live stream, so it gets no NATS server.
    packages = [
        package
        for package in host_config.package_names
        if host_config.install_services or package != "nats-server"
    ]
    package_list = " ".join(shlex.quote(package) for package in packages)
    dirs = " ".join(
        shlex.quote(path)
        for path in _bootstrap_dirs(
            services_config=services_config,
            repo_path=repo_path,
        )
    )
    writable_dirs = " ".join(
        shlex.quote(path) for path in _service_writable_dirs(services_config)
    )
    commands = [
        f"{become}apt-get update",
        f"{env_become}DEBIAN_FRONTEND=noninteractive apt-get install -y {package_list}",
        f"{become}groupadd --system {shlex.quote(services_config.group)} 2>/dev/null || true",
        (
            f"id -u {shlex.quote(services_config.user)} >/dev/null 2>&1 || "
            f"{become}useradd --system --create-home "
            f"--gid {shlex.quote(services_config.group)} "
            f"--shell /usr/sbin/nologin {shlex.quote(services_config.user)}"
        ),
        f"{become}install -d -m 0755 {dirs}",
        (
            f"{become}chown -R "
            f"{shlex.quote(services_config.user)}:{shlex.quote(services_config.group)} "
            f"{writable_dirs}"
        ),
        _service_user_home_command(become, services_config),
        _repo_owner_command(host_config, services_config, repo_path),
        _as_service_user(services_config, _rustup_command(host_config.rust_toolchain)),
    ]
    if host_config.install_services:
        commands.append(_nats_server_command(become))
    return _join_remote_commands(commands)


def _nats_server_command(become: str) -> str:
    # Write the config only while it is still the package's stock file, so a
    # re-run never restarts a NATS server that is carrying the live stream,
    # and an operator's own edits are kept. `dpkg -s` fails first when the
    # package is missing, since `dpkg -V` would then report no changed files.
    #
    # The GOMAXPROCS drop-in is written only where there is none, and goes in
    # first, so a new server starts with it. A server already running picks
    # it up at its next restart, which a re-run does not do.
    conf = shlex.quote(NATS_SERVER_CONF_PATH)
    dropin = shlex.quote(NATS_SERVER_DROPIN_PATH)
    dropin_dir = shlex.quote(NATS_SERVER_DROPIN_PATH.rsplit("/", 1)[0])
    return (
        "dpkg -s nats-server >/dev/null && "
        f"if [ ! -e {dropin} ]; then "
        f"{become}install -d -m 0755 {dropin_dir} && "
        f"printf %s {shlex.quote(NATS_SERVER_DROPIN)} | {become}tee {dropin} >/dev/null && "
        f"{become}systemctl daemon-reload; fi && "
        f"if ! dpkg -V nats-server | grep -q ' {NATS_SERVER_CONF_PATH}$'; then "
        f"printf %s {shlex.quote(NATS_SERVER_CONF)} | {become}tee {conf} >/dev/null && "
        f"{become}systemctl restart nats-server; fi && "
        f"{become}systemctl enable --now nats-server"
    )


def _as_service_user(services_config: DeploymentConfig, command: str) -> str:
    """Run `command` as the service user, with that user's HOME.

    The service user owns the checkout, its `target/`, the Rust toolchain,
    and the deploy key, so a pull or build by whoever SSHed in, root
    included, never leaves files only root can replace.
    """
    return (
        f"sudo -u {shlex.quote(services_config.user)} -H "
        f"sh -c {shlex.quote(command)}"
    )


def _service_user_home_command(become: str, services_config: DeploymentConfig) -> str:
    # `useradd --create-home` makes it for a new user; an older one may lack it.
    user = shlex.quote(services_config.user)
    group = shlex.quote(services_config.group)
    return (
        f'{become}install -d -m 0750 -o {user} -g {group} '
        f'"$(getent passwd {user} | cut -d: -f6)"'
    )


def _repo_checkout_command(
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    repo_path: str,
) -> str:
    if host_config.repo_url is None:
        raise ValueError("repo_url is required for checkout")
    repo_url = shlex.quote(host_config.repo_url)
    repo_path_q = shlex.quote(repo_path)
    branch = shlex.quote(host_config.branch)
    git = _git_command(host_config)
    return _as_service_user(
        services_config,
        _join_remote_commands(
            [
                (
                    f"if [ ! -d {repo_path_q}/.git ]; then "
                    f"{git} clone --branch {branch} {repo_url} {repo_path_q}; "
                    f"else cd {repo_path_q} && {git} fetch origin {branch} "
                    f"&& git checkout {branch} && {git} pull --ff-only origin {branch}; "
                    "fi"
                ),
                f"cd {repo_path_q} && git remote set-url origin {repo_url}",
                (
                    f"cd {repo_path_q} && git config core.sshCommand "
                    f"{shlex.quote(host_config.git_ssh_command)}"
                    if host_config.git_ssh_command
                    else "true"
                ),
            ]
        ),
    )


def _repo_owner_command(
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    repo_path: str,
) -> str:
    # Also hands back anything an earlier pull or build as root left behind.
    return (
        f"{host_config.become_prefix()}chown -R "
        f"{shlex.quote(services_config.user)}:{shlex.quote(services_config.group)} "
        f"{shlex.quote(repo_path)}"
    )


def _build_release_command(
    services_config: DeploymentConfig,
    repo_path: str,
    rust_toolchain: str,
) -> str:
    repo_path_q = shlex.quote(repo_path)
    toolchain = shlex.quote(rust_toolchain)
    return _as_service_user(
        services_config,
        _join_remote_commands_in_dir(
            repo_path_q,
            [
                f"$HOME/.cargo/bin/rustup default {toolchain}",
                BUILD_RELEASE_SCRIPT,
            ],
        ),
    )


def _git_command(host_config: HostDeployConfig) -> str:
    if not host_config.git_ssh_command:
        return "git"
    return f"GIT_SSH_COMMAND={shlex.quote(host_config.git_ssh_command)} git"


# Units that recorded spot and perp in one process, before each category got
# its own unit (see `CATEGORY_RECORDERS` in services.py).
COMBINED_CATEGORY_RECORDER_UNITS = (
    "algo-mm-recorder-binance.service",
    "algo-mm-recorder-bybit.service",
    "algo-mm-recorder-okx.service",
)


def _install_services_command(
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    repo_path: str,
) -> str:
    become = host_config.become_prefix()
    repo_path_q = shlex.quote(repo_path)
    bundle_dir = shlex.quote(host_config.bundle_dir)
    config_path = shlex.quote(host_config.remote_services_config_path)
    service_units = " ".join(
        shlex.quote(service.unit_name)
        for service in services_config.recorders
    )
    # Recorder units were named algo-mm-capture-<venue>.service, and the
    # venues that now record each category in its own unit had one unit for
    # both. Stop and remove those first: a replacement started beside its old
    # twin would fail on the archive lock the old one still holds.
    configured_units = {service.unit_name for service in services_config.recorders}
    combined_units = " ".join(
        f"/etc/systemd/system/{unit}"
        for unit in COMBINED_CATEGORY_RECORDER_UNITS
        if unit not in configured_units
    )
    retire_legacy_units = (
        f"for unit in /etc/systemd/system/algo-mm-capture-*.service {combined_units}; do "
        '[ -e "$unit" ] || continue; '
        f'{become}systemctl disable --now "$(basename "$unit")" && {become}rm -f "$unit"; '
        f"done && {become}systemctl daemon-reload"
    )
    # The viewer unit was algo-mm-market-data-viewer.service. It holds the
    # viewer port, so stop it, and start its replacement only where the old
    # one was installed: a fresh viewer is still enabled by hand.
    legacy_viewer = "/etc/systemd/system/algo-mm-market-data-viewer.service"
    start_viewer = (
        f" && {become}systemctl enable --now {services_config.viewer_service.unit_name}"
        if services_config.viewer_service.enabled
        else ""
    )
    retire_legacy_viewer = (
        f"if [ -e {legacy_viewer} ]; then "
        f"{become}systemctl disable --now algo-mm-market-data-viewer.service && "
        f"{become}rm -f {legacy_viewer} && {become}systemctl daemon-reload{start_viewer}; fi"
    )
    enable_recording = (
        f"{retire_legacy_units} && "
        f"{become}systemctl enable {service_units} && {become}systemctl restart {service_units}"
        if host_config.enable_recorders and service_units
        else "true"
    )
    instruments_dir = shlex.quote(services_config.recorded_instruments_dir)
    runs_stats = (
        host_config.runs_market_stats_job and services_config.market_stats_job.enabled
    )
    stats_mode = "config" if host_config.runs_market_stats_job else "off"
    commands = [
        # Clear an earlier bundle, so a unit it held is not installed again.
        f"rm -rf {bundle_dir}",
        (
            f"PYTHONPATH=src python3 scripts/deployment/services.py generate --config {config_path} "
            f"--output-dir {bundle_dir} --market-stats-job {stats_mode}"
        ),
        f"{become}install -d -m 0755 /opt/algo-mm/bin /etc/algo-mm /etc/systemd/system",
        f"{become}install -m 0755 {bundle_dir}/bin/algo-mm-spool-ingest.sh /opt/algo-mm/bin/algo-mm-spool-ingest.sh",
        f"{become}install -m 0755 {bundle_dir}/bin/algo-mm-catalog-upload.sh /opt/algo-mm/bin/algo-mm-catalog-upload.sh",
        f"{become}install -m 0755 {bundle_dir}/bin/algo-mm-manifest-export.sh /opt/algo-mm/bin/algo-mm-manifest-export.sh",
        *(
            [
                f"{become}install -m 0755 {bundle_dir}/bin/algo-mm-hourly-market-stats.sh /opt/algo-mm/bin/algo-mm-hourly-market-stats.sh"
            ]
            if runs_stats
            else []
        ),
        (
            f"test -f {shlex.quote(services_config.env_file)} || "
            f"{become}install -m 0640 -o root -g {shlex.quote(services_config.group)} "
            f"{bundle_dir}/etc/algo-mm.env.example {shlex.quote(services_config.env_file)}"
        ),
        *(
            [
                f"{become}install -d -m 0755 {instruments_dir}",
                f"{become}install -m 0644 {bundle_dir}/etc/recorded-instruments/*.json {instruments_dir}/",
            ]
            if services_config.recorders
            else []
        ),
        f"{become}install -m 0644 {bundle_dir}/systemd/*.service /etc/systemd/system/",
        f"{become}install -m 0644 {bundle_dir}/systemd/*.timer /etc/systemd/system/",
        # CPU weights for strategies, NATS, and SSH sessions, units this
        # bundle does not write. A reload applies them to running units.
        *(
            f"{become}install -D -m 0644 {bundle_dir}/systemd/{directory}/{DROPIN_FILE_NAME} "
            f"/etc/systemd/system/{directory}/{DROPIN_FILE_NAME}"
            for directory, _, _ in DROPINS
        ),
        f"{become}systemctl daemon-reload",
        retire_legacy_viewer,
        f"{become}systemctl enable --now algo-mm-spool-ingest.timer",
        f"{become}systemctl enable --now algo-mm-catalog-upload.timer",
        f"{become}systemctl enable --now algo-mm-manifest-export.timer",
        (
            f"{become}systemctl enable --now {MARKET_STATS_TIMER}"
            if runs_stats
            else retire_market_stats_job_command(become)
        ),
        *segment_compaction.install_commands(services_config, become),
        enable_recording,
    ]
    return _join_remote_commands_in_dir(repo_path_q, commands)


def _install_market_stats_job_command(
    host_config: HostDeployConfig,
    services_config: DeploymentConfig,
    repo_path: str,
) -> str:
    return _join_remote_commands_in_dir(
        shlex.quote(repo_path),
        install_market_stats_job_commands(
            become=host_config.become_prefix(),
            bundle_dir=shlex.quote(host_config.bundle_dir),
            config_path=shlex.quote(host_config.remote_services_config_path),
            env_file=shlex.quote(services_config.env_file),
            group=shlex.quote(services_config.group),
        ),
    )


def _bootstrap_dirs(
    *,
    services_config: DeploymentConfig,
    repo_path: str,
) -> set[str]:
    dirs = {
        "/etc/algo-mm",
        "/opt/algo-mm/bin",
        services_config.market_data_root,
        services_config.catalog_root,
        services_config.segment_spool_root,
        services_config.diagnostic_spool_root,
        repo_path,
    }
    if services_config.market_stats_job.enabled:
        dirs.add(services_config.market_stats_job.output_root)
    return dirs


def _service_writable_dirs(services_config: DeploymentConfig) -> set[str]:
    dirs = {
        services_config.market_data_root,
        services_config.catalog_root,
        services_config.segment_spool_root,
        services_config.diagnostic_spool_root,
    }
    if services_config.market_stats_job.enabled:
        dirs.add(services_config.market_stats_job.output_root)
    return dirs


def _install_file_command(
    host_config: HostDeployConfig,
    source: str,
    dest: str,
    *,
    mode: str,
    owner: str,
    group: str,
) -> str:
    become = host_config.become_prefix()
    return (
        f"{become}install -m {shlex.quote(mode)} "
        f"-o {shlex.quote(owner)} -g {shlex.quote(group)} "
        f"{shlex.quote(source)} {shlex.quote(dest)}"
    )


def _rustup_command(rust_toolchain: str) -> str:
    toolchain = shlex.quote(rust_toolchain)
    return _join_remote_commands(
        [
            (
                'if [ ! -x "$HOME/.cargo/bin/rustup" ]; then '
                "curl https://sh.rustup.rs -sSf | sh -s -- -y --no-modify-path "
                f"--default-toolchain {toolchain}; "
                "fi"
            ),
            f"$HOME/.cargo/bin/rustup toolchain install {toolchain}",
            f"$HOME/.cargo/bin/rustup default {toolchain}",
        ]
    )


def _ssh_action(
    host_config: HostDeployConfig,
    description: str,
    command: str,
) -> HostDeployAction:
    return HostDeployAction(
        kind="ssh",
        description=description,
        argv=tuple(_ssh_argv(host_config, command)),
    )


def _upload_action(
    host_config: HostDeployConfig,
    description: str,
    local_path: str | Path,
    remote_path: str,
) -> HostDeployAction:
    return HostDeployAction(
        kind="upload",
        description=description,
        argv=tuple(_scp_argv(host_config, local_path, remote_path)),
    )


def _ssh_argv(host_config: HostDeployConfig, command: str) -> list[str]:
    argv = ["ssh", *host_config.ssh_args]
    if host_config.ssh_port != 22:
        argv.extend(["-p", str(host_config.ssh_port)])
    argv.extend([host_config.ssh_target, command])
    return argv


def _scp_argv(
    host_config: HostDeployConfig,
    local_path: str | Path,
    remote_path: str,
) -> list[str]:
    argv = ["scp", *host_config.ssh_args]
    if host_config.ssh_port != 22:
        argv.extend(["-P", str(host_config.ssh_port)])
    argv.extend([str(local_path), f"{host_config.ssh_target}:{remote_path}"])
    return argv


def _join_remote_commands(commands: list[str]) -> str:
    return " && ".join(f"({command})" for command in commands)


def _join_remote_commands_in_dir(directory: str, commands: list[str]) -> str:
    return f"cd {directory} && " + _join_remote_commands(commands)


def _arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="deployment-hosts",
        description="Plan or execute host bootstrap/install steps for algo-mm services.",
    )
    parser.add_argument("--host-config", required=True, help="host deployment JSON")
    parser.add_argument("--services-config", required=True, help="production services JSON")
    parser.add_argument("--execute", action="store_true", help="run the SSH/SCP plan")
    return parser


def _optional_path_str(value: Any, *, base_dir: Path) -> str | None:
    if value is None:
        return None
    path = Path(str(value))
    if not path.is_absolute():
        path = base_dir / path
    return str(path)


if __name__ == "__main__":
    raise SystemExit(main())
