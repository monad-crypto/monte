from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import shlex
import subprocess
from tempfile import TemporaryDirectory
import unittest

from algo_trading.deployment.hosts import (
    HostDeployConfig,
    build_host_deploy_plan,
    execute_host_deploy_plan,
    host_config_placeholders,
    main,
)
from algo_trading.deployment.services import DeploymentConfig

REPO_ROOT = Path(__file__).resolve().parents[1]


def _as_service_user(command: str, user: str = "algo") -> str:
    """Return the command a `sudo -u <user> -H sh -c` wrapper runs."""
    argv = shlex.split(command)
    if argv[:6] != ["sudo", "-u", user, "-H", "sh", "-c"] or len(argv) != 7:
        raise AssertionError(f"not run as {user}: {command}")
    return argv[6]


class DeploymentHostsTests(unittest.TestCase):
    def test_build_host_deploy_plan_bootstraps_and_installs_services(self) -> None:
        services = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/algo-mm",
                "user": "algo",
                "group": "algo",
                "market_data_root": "/data/market_data",
                "catalog_root": "/data/catalog",
                "rclone_remote": "hetzner:team-bucket",
                "rclone_config_path": "/etc/algo-mm/rclone.conf",
                "market_stats_job": {
                    "enabled": True,
                    "output_root": "/data/hourly-market-stats",
                },
                "recorders": [
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    }
                ],
            }
        )
        host = HostDeployConfig.from_dict(
            {
                "host": "203.0.113.10",
                "ssh_user": "root",
                "ssh_args": ["-o", "BatchMode=yes"],
                "repo_url": "git@example.com:team/algo-mm.git",
                "branch": "main",
                "git_ssh_command": "ssh -i ~/.ssh/algo-trading-deploy -o IdentitiesOnly=yes",
                "local_rclone_config_path": "rclone.conf",
            }
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="deploy/production-services.json",
        )

        descriptions = [action.description for action in plan.actions]
        self.assertEqual(
            descriptions,
            [
                "bootstrap host packages and directories",
                "checkout algo-mm repository",
                "upload production services config",
                "install production services config",
                "upload rclone config",
                "install rclone config",
                "build release binaries",
                "generate and install systemd services",
            ],
        )
        bootstrap = plan.actions[0].argv[-1]
        self.assertIn("apt-get update", bootstrap)
        self.assertIn("apt-get install -y", bootstrap)
        self.assertIn("postgresql-client", bootstrap)
        self.assertIn("/data/hourly-market-stats", bootstrap)
        self.assertIn("chown -R algo:algo", bootstrap)
        # The service user owns the checkout, even when root deploys, and the
        # toolchain lives in that user's home, which older users may lack.
        self.assertIn("chown -R algo:algo /srv/algo-mm", bootstrap)
        self.assertIn(
            'install -d -m 0750 -o algo -g algo "$(getent passwd algo | cut -d: -f6)"',
            bootstrap,
        )
        self.assertIn(
            "sudo -u algo -H sh -c "
            + shlex.quote(
                '(if [ ! -x "$HOME/.cargo/bin/rustup" ]; then '
                "curl https://sh.rustup.rs -sSf | sh -s -- -y --no-modify-path "
                "--default-toolchain 1.95.0; fi) && "
                "($HOME/.cargo/bin/rustup toolchain install 1.95.0) && "
                "($HOME/.cargo/bin/rustup default 1.95.0)"
            ),
            bootstrap,
        )
        self.assertIn("/data/catalog", bootstrap)
        self.assertIn("/data/algo-mm-segment-spool", bootstrap)
        # NATS carries the live stream. Its GOMAXPROCS drop-in is written only
        # where there is none, and its config only while it is the package's
        # stock file, so a re-run never restarts a running server.
        self.assertIn("nats-server", bootstrap.split("apt-get install -y", 1)[1].split(")", 1)[0])
        self.assertIn(
            "dpkg -s nats-server >/dev/null && "
            "if [ ! -e /etc/systemd/system/nats-server.service.d/gomaxprocs.conf ]; then "
            "install -d -m 0755 /etc/systemd/system/nats-server.service.d && "
            "printf %s '[Service]\nEnvironment=GOMAXPROCS=2\n' | "
            "tee /etc/systemd/system/nats-server.service.d/gomaxprocs.conf >/dev/null && "
            "systemctl daemon-reload; fi && "
            "if ! dpkg -V nats-server | grep -q ' /etc/nats-server.conf$'; then "
            "printf %s 'host: 127.0.0.1\nport: 4222\nmax_payload: 8MB\nhttp: 127.0.0.1:8222\n' | "
            "tee /etc/nats-server.conf >/dev/null && "
            "systemctl restart nats-server; fi && systemctl enable --now nats-server",
            bootstrap,
        )

        checkout = _as_service_user(plan.actions[1].argv[-1])
        self.assertIn("GIT_SSH_COMMAND='ssh -i ~/.ssh/algo-trading-deploy -o IdentitiesOnly=yes' git clone --branch main", checkout)
        self.assertIn("/srv/algo-mm", checkout)
        self.assertIn("git config core.sshCommand 'ssh -i ~/.ssh/algo-trading-deploy -o IdentitiesOnly=yes'", checkout)

        upload = plan.actions[2].argv
        self.assertEqual(upload[0], "scp")
        self.assertIn("deploy/production-services.json", upload)
        self.assertEqual(upload[-1], "root@203.0.113.10:/tmp/algo-mm-production-services.json")

        build = _as_service_user(plan.actions[6].argv[-1])
        self.assertEqual(
            build,
            "cd /srv/algo-mm && ($HOME/.cargo/bin/rustup default 1.95.0) && "
            "(scripts/deployment/build-release.sh)",
        )

        install = plan.actions[7].argv[-1]
        self.assertIn("cd /srv/algo-mm &&", install)
        self.assertIn("scripts/deployment/services.py generate", install)
        self.assertIn(
            "install -m 0755 /tmp/algo-mm-production-services/bin/algo-mm-hourly-market-stats.sh /opt/algo-mm/bin/algo-mm-hourly-market-stats.sh",
            install,
        )
        self.assertIn(
            "install -m 0755 /tmp/algo-mm-production-services/bin/algo-mm-manifest-export.sh /opt/algo-mm/bin/algo-mm-manifest-export.sh",
            install,
        )
        # The CPU weight drop-ins go in before the reload that applies them.
        for dropin in (
            "algo-mm-strategy-.service.d",
            "nats-server.service.d",
            "user.slice.d",
        ):
            command = (
                f"install -D -m 0644 /tmp/algo-mm-production-services/systemd/{dropin}/cpu-weight.conf "
                f"/etc/systemd/system/{dropin}/cpu-weight.conf"
            )
            self.assertIn(command, install)
            self.assertLess(
                install.index(command),
                install.index("systemctl daemon-reload", install.index(command)),
            )
        self.assertIn("systemctl enable --now algo-mm-spool-ingest.timer", install)
        self.assertIn("install -m 0755 /tmp/algo-mm-production-services/bin/algo-mm-spool-ingest.sh /opt/algo-mm/bin/algo-mm-spool-ingest.sh", install)
        self.assertIn("systemctl enable --now algo-mm-catalog-upload.timer", install)
        self.assertIn("systemctl enable --now algo-mm-manifest-export.timer", install)
        self.assertIn("systemctl enable --now algo-mm-hourly-market-stats.timer", install)
        self.assertIn("systemctl enable algo-mm-recorder-coinbase.service", install)
        self.assertIn("systemctl restart algo-mm-recorder-coinbase.service", install)
        # Units from before the recorder rename are stopped and removed before
        # their replacements start, so the two never contend for the archive.
        retire = install.index("/etc/systemd/system/algo-mm-capture-*.service")
        self.assertLess(retire, install.index("systemctl enable algo-mm-recorder-coinbase.service"))
        self.assertIn('systemctl disable --now "$(basename "$unit")"', install)
        # The renamed viewer unit replaces its old twin, which holds the port.
        self.assertIn(
            "if [ -e /etc/systemd/system/algo-mm-market-data-viewer.service ]; then "
            "systemctl disable --now algo-mm-market-data-viewer.service",
            install,
        )

    def test_install_starts_the_renamed_viewer_only_where_the_old_one_ran(self) -> None:
        def install_command(viewer_enabled: bool) -> str:
            plan = build_host_deploy_plan(
                host_config=HostDeployConfig.from_dict({"host": "example.invalid"}),
                services_config=DeploymentConfig.from_dict(
                    {"repo_path": "/srv/algo-mm", "viewer_service": {"enabled": viewer_enabled}}
                ),
                services_config_path="production-services.json",
            )
            return next(
                action.argv[-1]
                for action in plan.actions
                if action.description == "generate and install systemd services"
            )

        start = "systemctl daemon-reload && systemctl enable --now algo-mm-live-viewer.service; fi"
        self.assertIn(start, install_command(True))
        self.assertNotIn("algo-mm-live-viewer", install_command(False))

    def test_install_retires_combined_category_units_before_the_split_ones_start(self) -> None:
        recorders = [
            {
                "name": f"binance-{category}",
                "binary": "binance_recorder",
                "instruments": [{"category": category, "symbol": "BTCUSDT"}],
                "extra_env": {"BINANCE_CATEGORY": category},
            }
            for category in ("spot", "perp")
        ]
        plan = build_host_deploy_plan(
            host_config=HostDeployConfig.from_dict({"host": "example.invalid"}),
            services_config=DeploymentConfig.from_dict(
                {"repo_path": "/srv/algo-mm", "recorders": recorders}
            ),
            services_config_path="production-services.json",
        )
        install = next(
            action.argv[-1]
            for action in plan.actions
            if action.description == "generate and install systemd services"
        )

        # The combined unit holds the whole Binance archive, so the split
        # units would fail on its lock until it is stopped.
        retire = install.index("/etc/systemd/system/algo-mm-recorder-binance.service ")
        self.assertIn("/etc/systemd/system/algo-mm-recorder-okx.service", install)
        self.assertLess(
            retire,
            install.index(
                "systemctl enable algo-mm-recorder-binance-spot.service "
                "algo-mm-recorder-binance-perp.service"
            ),
        )

    def test_install_starts_the_compactor_before_recorders_restart_into_its_spool(self) -> None:
        def install_command(enabled: bool) -> str:
            plan = build_host_deploy_plan(
                host_config=HostDeployConfig.from_dict({"host": "example.invalid"}),
                services_config=DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/algo-mm",
                        "segment_compaction": {"enabled": enabled},
                        "recorders": [
                            {
                                "name": "coinbase",
                                "binary": "coinbase_recorder",
                                "instruments": [{"product_id": "MON-USD"}],
                            }
                        ],
                    }
                ),
                services_config_path="production-services.json",
            )
            return next(
                action.argv[-1]
                for action in plan.actions
                if action.description == "generate and install systemd services"
            )

        install = install_command(True)
        self.assertIn(
            "install -d -m 0755 -o algo -g algo /data/algo-mm-compaction-spool", install
        )
        self.assertLess(
            install.index("systemctl restart algo-mm-segment-compactor.service"),
            install.index("systemctl restart algo-mm-recorder-coinbase.service"),
        )
        self.assertNotIn("algo-mm-segment-compactor", install_command(False))

    def test_install_puts_recorded_instruments_files_where_units_read_them(self) -> None:
        def install_command(instruments: object) -> str:
            plan = build_host_deploy_plan(
                host_config=HostDeployConfig.from_dict({"host": "example.invalid"}),
                services_config=DeploymentConfig.from_dict(
                    {
                        "repo_path": "/srv/algo-mm",
                        "recorders": [
                            {
                                "name": "kuru2",
                                "binary": "kuru2_recorder",
                                "instruments": instruments,
                            }
                        ],
                    }
                ),
                services_config_path="production-services.json",
            )
            return next(
                action.argv[-1]
                for action in plan.actions
                if action.description == "generate and install systemd services"
            )

        listed = install_command([{"market_address": "0xc9de"}])
        copy = (
            "install -m 0644 /tmp/algo-mm-production-services/etc/recorded-instruments/*.json "
            "/etc/algo-mm/recorded-instruments/"
        )
        self.assertIn(copy, listed)
        self.assertLess(listed.index(copy), listed.index("systemctl restart"))

    def test_host_config_rejects_the_renamed_enable_capture_services_key(self) -> None:
        with self.assertRaisesRegex(ValueError, "renamed to enable_recorders"):
            HostDeployConfig.from_dict(
                {"host": "host.example.com", "enable_capture_services": False}
            )

    def test_research_host_builds_without_installing_services(self) -> None:
        services = DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/algo-mm",
                "recorders": [
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    }
                ],
            }
        )
        host = HostDeployConfig.from_dict(
            {
                "host": "research.example.com",
                "repo_url": "git@example.com:team/algo-mm.git",
                "local_rclone_config_path": "/tmp/rclone.conf",
                "install_services": False,
            }
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
        )

        self.assertEqual(
            [action.description for action in plan.actions],
            [
                "bootstrap host packages and directories",
                "checkout algo-mm repository",
                "upload rclone config",
                "install rclone config",
                "build release binaries",
            ],
        )
        commands = "\n".join(" ".join(action.argv) for action in plan.actions)
        self.assertNotIn("nats", commands)
        self.assertNotIn("systemctl", commands)
        self.assertNotIn("production-services", commands)
        self.assertIn("/srv/algo-mm", plan.actions[0].argv[-1])

    def _stats_services(self, *, enabled: bool = True) -> DeploymentConfig:
        return DeploymentConfig.from_dict(
            {
                "repo_path": "/srv/algo-mm",
                "rclone_remote": "hetzner:team-bucket",
                "rclone_config_path": "/etc/algo-mm/rclone.conf",
                "market_stats_job": {"enabled": enabled, "database_upload": True},
                "recorders": [
                    {
                        "name": "coinbase",
                        "binary": "coinbase_recorder",
                        "instruments": [{"product_id": "MON-USD"}],
                    }
                ],
            }
        )

    def test_research_host_can_run_only_the_stats_job_fetching_its_day(self) -> None:
        host = HostDeployConfig.from_dict(
            {
                "host": "research.example.com",
                "repo_url": "git@example.com:team/algo-mm.git",
                "install_services": False,
                "market_stats_job": True,
            }
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=self._stats_services(),
            services_config_path="services.json",
        )

        self.assertEqual(
            [action.description for action in plan.actions],
            [
                "bootstrap host packages and directories",
                "checkout algo-mm repository",
                "upload production services config",
                "install production services config",
                "build release binaries",
                "install hourly market stats job",
            ],
        )
        install = plan.actions[-1].argv[-1]
        self.assertIn("--market-stats-job fetch", install)
        self.assertIn(
            "test -f /etc/algo-mm/algo-mm.env || install -m 0640 -o root -g algo "
            "/tmp/algo-mm-production-services/etc/algo-mm-market-stats.env.example "
            "/etc/algo-mm/algo-mm.env",
            install,
        )
        self.assertIn("systemctl enable --now algo-mm-hourly-market-stats.timer", install)
        commands = "\n".join(" ".join(action.argv) for action in plan.actions)
        # Still no live stream, recorders, or upload from this host.
        self.assertNotIn("nats", commands)
        self.assertNotIn("recorder", commands)
        self.assertNotIn("catalog-upload", commands)
        self.assertNotIn("spool-ingest", commands)

    def test_research_host_stats_job_needs_it_enabled_in_services(self) -> None:
        host = HostDeployConfig.from_dict(
            {"host": "research.example.com", "install_services": False, "market_stats_job": True}
        )
        with self.assertRaisesRegex(ValueError, "does not enable market_stats_job"):
            build_host_deploy_plan(
                host_config=host,
                services_config=self._stats_services(enabled=False),
                services_config_path="services.json",
            )

    def test_recording_host_turned_off_retires_its_stats_job(self) -> None:
        def install(host_overrides: dict) -> str:
            host = HostDeployConfig.from_dict({"host": "prod.example.com", **host_overrides})
            plan = build_host_deploy_plan(
                host_config=host,
                services_config=self._stats_services(),
                services_config_path="services.json",
            )
            return plan.actions[-1].argv[-1]

        default = install({})
        self.assertIn("--market-stats-job config", default)
        self.assertIn("systemctl enable --now algo-mm-hourly-market-stats.timer", default)

        off = install({"market_stats_job": False})
        self.assertIn("--market-stats-job off", off)
        self.assertNotIn("bin/algo-mm-hourly-market-stats.sh /opt", off)
        self.assertNotIn("enable --now algo-mm-hourly-market-stats.timer", off)
        self.assertIn(
            "if [ -e /etc/systemd/system/algo-mm-hourly-market-stats.timer ]; then "
            "systemctl disable --now algo-mm-hourly-market-stats.timer && rm -f "
            "/etc/systemd/system/algo-mm-hourly-market-stats.timer "
            "/etc/systemd/system/algo-mm-hourly-market-stats.service "
            "/opt/algo-mm/bin/algo-mm-hourly-market-stats.sh && "
            "systemctl daemon-reload; fi",
            off,
        )
        # A bundle left from an earlier generate cannot reinstall the unit.
        self.assertLess(
            off.index("rm -rf /tmp/algo-mm-production-services"),
            off.index("services.py generate"),
        )

    def test_research_host_example_installs_no_services(self) -> None:
        host = HostDeployConfig.from_file(REPO_ROOT / "deploy/research-host.json.example")
        services = DeploymentConfig.from_file(
            REPO_ROOT / "deploy/production-services.json.example"
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
        )

        self.assertFalse(host.install_services)
        self.assertEqual(plan.actions[-1].description, "build release binaries")
        self.assertNotIn("systemctl", "\n".join(" ".join(a.argv) for a in plan.actions))

    def test_non_root_user_uses_sudo_and_custom_port(self) -> None:
        services = DeploymentConfig.from_dict({"repo_path": "/srv/algo-mm"})
        host = HostDeployConfig.from_dict(
            {
                "host": "host.example.com",
                "ssh_user": "deployer",
                "ssh_port": 2222,
                "bootstrap": False,
                "build_release": False,
                "enable_recorders": False,
            }
        )

        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
        )

        self.assertEqual(plan.actions[0].argv[:3], ("scp", "-P", "2222"))
        install_config = plan.actions[1].argv
        self.assertEqual(install_config[:3], ("ssh", "-p", "2222"))
        self.assertIn("deployer@host.example.com", install_config)
        self.assertIn("sudo install", install_config[-1])

        bootstrap_host = HostDeployConfig.from_dict(
            {
                "host": "host.example.com",
                "ssh_user": "deployer",
                "repo_url": "git@example.com:team/algo-mm.git",
            }
        )
        bootstrap_plan = build_host_deploy_plan(
            host_config=bootstrap_host,
            services_config=services,
            services_config_path="services.json",
        )
        self.assertIn("sudo chown -R algo:algo /srv/algo-mm", bootstrap_plan.actions[0].argv[-1])
        _as_service_user(bootstrap_plan.actions[1].argv[-1])

    def test_build_release_script_builds_every_service_binary_package(self) -> None:
        script = REPO_ROOT / "scripts" / "deployment" / "build-release.sh"
        text = script.read_text(encoding="utf-8")
        for package in (
            "algo-mm-market-data",
            "algo-mm-market-data-recorder",
            "algo-mm-market-data-backfill",
            "algo-mm-signal-sampling",
            "algo-mm-runtime",
            "algo-mm-live-viewer",
        ):
            self.assertIn(f"-p {package} ", text)
        self.assertIn("refusing to build as root", text)

        if os.geteuid() == 0:
            return  # the script refuses root before it reads its arguments
        result = subprocess.run(
            [str(script), "--bogus"], capture_output=True, text=True, check=False
        )
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("usage: build-release.sh [--pull]", result.stderr)

    def test_execute_host_deploy_plan_runs_each_action(self) -> None:
        services = DeploymentConfig.from_dict({"repo_path": "/srv/algo-mm"})
        host = HostDeployConfig.from_dict(
            {
                "host": "203.0.113.10",
                "bootstrap": False,
                "build_release": False,
            }
        )
        plan = build_host_deploy_plan(
            host_config=host,
            services_config=services,
            services_config_path="services.json",
        )
        calls: list[list[str]] = []

        def fake_runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
            calls.append(argv)
            return subprocess.CompletedProcess(argv, 0, "", "")

        results = execute_host_deploy_plan(plan, runner=fake_runner)

        self.assertEqual(len(results), len(plan.actions))
        self.assertEqual(calls, [list(action.argv) for action in plan.actions])

    def test_cli_refuses_host_configs_with_example_values(self) -> None:
        for example in ("production-host.json.example", "research-host.json.example"):
            with self.subTest(example=example):
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit):
                    main(
                        [
                            "--host-config",
                            str(REPO_ROOT / "deploy" / example),
                            "--services-config",
                            str(REPO_ROOT / "deploy/production-services.json.example"),
                        ]
                    )
                message = stderr.getvalue()
                self.assertIn("still has example values", message)
                self.assertIn("host (203.0.113.", message)
                self.assertIn("repo_url (git@github.com:your-org/", message)
                self.assertIn("local_rclone_config_path (", message)

    def test_host_config_placeholders_accepts_real_values(self) -> None:
        host = HostDeployConfig.from_dict(
            {
                "host": "46.224.0.10",
                "repo_url": "git@github.com:team/algo-trading.git",
                "local_rclone_config_path": "/tmp/rclone.conf",
            }
        )

        self.assertEqual(host_config_placeholders(host), [])

    def test_cli_plan_outputs_actions(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            host_path = root / "host.json"
            services_path = root / "services.json"
            host_path.write_text(
                json.dumps(
                    {
                        "host": "host.example.com",
                        "bootstrap": False,
                        "build_release": False,
                    }
                ),
                encoding="utf-8",
            )
            services_path.write_text(
                json.dumps({"repo_path": "/srv/algo-mm"}),
                encoding="utf-8",
            )

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = main(
                    [
                        "--host-config",
                        str(host_path),
                        "--services-config",
                        str(services_path),
                    ]
                )

            self.assertEqual(rc, 0)
            payload = json.loads(stdout.getvalue())
            self.assertEqual(payload["actions"][0]["kind"], "upload")


if __name__ == "__main__":
    unittest.main()
