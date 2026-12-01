import argparse
import os
from pathlib import Path
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "demo-assets/m2"))
from ops_common import load_config, read_environment


def main():
    parser = argparse.ArgumentParser(description="Run k6 on Atlas node C from Kali WSL.")
    parser.add_argument("scenario", choices=["latency", "sustained", "throughput", "rollout", "overload"])
    parser.add_argument("--duration", default="10s")
    parser.add_argument("--rate", type=int)
    parser.add_argument("--vus", type=int)
    args = parser.parse_args()

    names = ["MEDIA_CLIENT_ID", "MEDIA_CLIENT_SECRET", "FIELD_TEAM_CLIENT_ID", "FIELD_TEAM_CLIENT_SECRET"]
    values = read_environment()
    missing = [name for name in names if not values.get(name)]
    if missing:
        parser.error("Missing .env.m2 values: " + ", ".join(missing))
    config = load_config()
    env = {name: values[name] for name in names}
    env.update(
        BASE_URL=config["runner_client_url"], AUTH_URL=config["runner_auth_url"],
        SCENARIO=args.scenario, DURATION=args.duration, THINK_TIME="0",
    )
    for name, value in (("RATE", args.rate), ("VUS", args.vus)):
        if value is not None:
            if value < 1:
                parser.error(name + " must be positive")
            env[name] = str(value)
    for name in ("MEDIA_VUS", "FIELD_VUS"):
        if name in os.environ:
            env[name] = os.environ[name]
    script = ['set -eu', 'umask 077', 'cd "$HOME/.local/share/atlas-p2-runner"']
    script.extend("export " + name + "=" + shlex.quote(value) for name, value in env.items())
    script.append('mkdir -p evidence')
    script.append('export SUMMARY_JSON="evidence/$SCENARIO-$(date -u +%Y%m%dT%H%M%S%NZ).json"')
    script.append('printf "Runner %s, summary %s\\n" "$(hostname)" "$SUMMARY_JSON"')
    script.append('exec systemd-run --user --scope --quiet -p MemoryMax=2300M -- ./k6 run --address 127.0.0.1:0 m2.js')
    result = subprocess.run(["ssh", "-T", "atlas-do-c", "bash -s"], input=("\n".join(script) + "\n").encode())
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
