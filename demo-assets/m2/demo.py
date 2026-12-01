"""Run one explicit Atlas demo phase. Setup/deploy never starts the satellite exam."""

import argparse
import base64
import datetime
import errno
import getpass
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

from ops_common import ASSETS, KUBECONFIG, PRIVATE, ROOT, Runner, kube, load_config, read_environment, save_json, utc_now, write_private

SATELLITE = "https://satellite.naufarrel.dev"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def port_available(port):
    with socket.socket() as listener:
        if os.name != "nt":
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            listener.bind(("127.0.0.1", port))
        except OSError as error:
            if error.errno == errno.EADDRINUSE:
                return False
            raise
    return True


class Demo:
    def __init__(self, config, runner, run_id):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,100}", run_id):
            raise ValueError("Invalid run ID; use a short name without directory separators")
        self.config, self.runner, self.run_id = config, runner, run_id
        self.evidence = PRIVATE / "evidence" / run_id
        self.values = read_environment() if (ROOT / ".env.m2").exists() else {}

    def kubectl(self, *arguments, **kwargs):
        return self.runner.run(kube(self.config, *arguments), **kwargs)

    def required(self, name):
        value = self.values.get(name)
        if not value and not self.runner.dry_run:
            raise ValueError("Missing local environment value: " + name)
        return value or "dry-run-value"

    def request(self, origin, path, *, token=None, payload=None, method=None):
        method = method or ("POST" if payload is not None else "GET")
        if self.runner.dry_run:
            print("PLAN HTTP", method, origin + path, "(credentials omitted)", file=sys.stderr)
            return {"dry_run": True}
        headers = {"Content-Type": "application/json", "X-Correlation-ID": "atlas-" + self.run_id}
        if token:
            headers["Authorization"] = "Bearer " + token
        if origin == SATELLITE:
            return self._satellite_request(path, method, headers, payload)
        request = urllib.request.Request(origin.rstrip("/") + path, method=method, headers=headers,
                                         data=json.dumps(payload).encode() if payload is not None else None)
        started = time.monotonic()
        try:
            with urllib.request.build_opener(NoRedirect).open(request, timeout=60) as response:
                result = json.load(response)
                print(f"HTTP {response.status} time_total={time.monotonic() - started:.3f}s", file=sys.stderr)
                return result
        except urllib.error.HTTPError as error:
            raise RuntimeError(f"HTTP {error.code} at {path}; response body omitted") from None

    def _satellite_request(self, path, method, headers, payload):
        # Keep credentials off the command line and disable user curlrc settings.
        config = ["header = " + json.dumps(f"{name}: {value}") for name, value in headers.items()]
        if payload is not None:
            config.append("data-binary = " + json.dumps(json.dumps(payload)))
        command = [
            "curl", "--disable", "--silent", "--show-error", "--proto", "=https",
            "--retry", "0", "--max-time", "60", "--config", "-",
            "--request", method, "--write-out", "\n%{http_code}", "--url", SATELLITE + path,
        ]
        started = time.monotonic()
        response = self.runner.run(command, data=("\n".join(config) + "\n").encode(), private=True, timeout=65)
        body, _, status = response.rpartition(b"\n")
        code = int(status)
        if not 200 <= code < 300:
            raise RuntimeError(f"HTTP {code} at {path}; response body omitted")
        result = json.loads(body)
        print(f"HTTP {code} time_total={time.monotonic() - started:.3f}s", file=sys.stderr)
        return result

    def login(self, prefix):
        result = self.request(self.config["auth_url"], "/auth/login", payload={
            "client_id": self.required(prefix + "_CLIENT_ID"), "client_secret": self.required(prefix + "_CLIENT_SECRET")})
        return "dry-run-client-token" if self.runner.dry_run else result["access_token"]

    def emit(self, name, value):
        if not self.runner.dry_run:
            save_json(self.evidence / name, value)
        print(json.dumps(value, indent=2, ensure_ascii=False))

    def apply(self, value, private=False):
        return self.kubectl("apply", "-f", "-", data=json.dumps(value).encode(), private=private)

    def configure_exam(self):
        ns = self.config["namespace"]
        self.apply({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": "tester-agent"}})
        for filename, name, namespace in [("pantai.key", "pantai-key", ns), ("tester.key", "tester-key", "tester-agent")]:
            if self.runner.dry_run:
                raw = b"dry-run-placeholder"
            else:
                raw = (PRIVATE / filename).read_bytes()
                if not raw.startswith(b"01-Atlas.") or len(raw.splitlines()) != 1:
                    raise ValueError("Invalid exam key format: " + filename)
            self.apply({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": name, "namespace": namespace},
                        "type": "Opaque", "data": {"key": base64.b64encode(raw).decode()}}, private=True)
        self.kubectl("-n", ns, "patch", "deployment", "sensor-pantai", "--type=strategic", "--patch-file", ASSETS / "sensor-exam.patch.json")
        self.kubectl("apply", "-f", ASSETS / "tester-manifest.yaml")
        # Refresh envFrom values even when image tags have not changed.
        self.kubectl("-n", ns, "rollout", "restart", "deployment/aggregator")
        self.kubectl("-n", ns, "rollout", "status", "deployment/aggregator", "--timeout=5m")
        self.kubectl("-n", ns, "rollout", "status", "deployment/sensor-pantai", "--timeout=5m")
        self.kubectl("-n", "tester-agent", "rollout", "status", "daemonset/tester-agent", "--timeout=5m")

    def deploy(self):
        for key in ["SATELLITE_TOKEN", "AUDIT_TOKEN", "PANTAI_AUTH_TOKEN"]:
            self.required(key)
        if not self.runner.dry_run:
            for filename in ["pantai.key", "tester.key"]:
                if not (PRIVATE / filename).is_file():
                    raise ValueError("Prepare local exam key first: " + filename)
                raw = (PRIVATE / filename).read_bytes()
                if not raw.startswith(b"01-Atlas.") or len(raw.splitlines()) != 1:
                    raise ValueError("Invalid exam key format: " + filename)
        from cluster import Cluster
        verified = Cluster(self.config, self.runner).verify()
        command = [sys.executable, str(ROOT / "scripts/deploy-k8s.py"), "--build", "--overlay", "demo",
                   "--enable-ingestion", "--enable-telemetry", "--kubeconfig", str(KUBECONFIG), "--context", self.config["context"],
                   "--tag", self.config["image_tag"], "--load-vms", *[node["ssh"] for node in self.config["nodes"]],
                   "--demo-node-ips", *[node["ip"] for node in self.config["nodes"]]]
        if cidrs := verified.get("node_pod_cidrs"):
            command += ["--demo-pod-cidrs", *cidrs]
        self.runner.run(command, timeout=3600, stream=True)
        self.configure_exam()

    def satellite_preflight(self):
        result = self.kubectl("-n", self.config["namespace"], "exec", "deployment/aggregator", "--",
                              "data-tool", "-mode", "satellite-checkpoint", "-config", "/etc/atlas/data/config.json")
        state = {"dry_run": True} if self.runner.dry_run else json.loads(result)
        self.emit("satellite-checkpoint.json", state)
        if not self.runner.dry_run and state.get("has_checkpoint") is not False:
            raise ValueError("Satellite storage already has a checkpoint; use clean exam storage before starting the feed")

    def start_satellite(self):
        token = self.required("SATELLITE_TOKEN")
        state_file = PRIVATE / "satellite-start-state.json"
        fingerprint = hashlib.sha256(token.encode()).hexdigest()
        if not self.runner.dry_run and state_file.exists():
            state = json.loads(state_file.read_text())
            if state.get("token_fingerprint") == fingerprint:
                raise ValueError("This token already has a local start receipt; no second start was sent")
        self.satellite_preflight()
        result = self.request(SATELLITE, "/v1/exam/start", token=token, method="POST")
        if not self.runner.dry_run:
            save_json(state_file, {"token_fingerprint": fingerprint, "run_id": self.run_id, "started_at": utc_now()})
        self.emit("satellite-exam-start.json", result)

    def exam(self, problem, since=None):
        if problem == "p5":
            self.p5_window(since)
        result = self.kubectl("exec", "-n", "tester-agent", "daemonset/tester-agent", "--", "/app", "run", "exam", problem)
        if not self.runner.dry_run:
            write_private(self.evidence / (problem + "-exam.txt"), result)
            print(result.decode(errors="replace"))

    def p5_window(self, since=None):
        if not since:
            page = self.request(self.config["sensor_url"], "/v1/observations?limit=1", token=self.required("PANTAI_AUTH_TOKEN"))
            since = "dry-run-sensor-time" if self.runner.dry_run else page.get("generated_at")
        if not since:
            raise ValueError("Cannot determine sensor observation time; provide --since RFC3339 explicitly")
        if not self.runner.dry_run and datetime.datetime.fromisoformat(since.replace("Z", "+00:00")).tzinfo is None:
            raise ValueError("P5 --since must include its timezone")
        self.emit("p5-window.json", {"since": since, "started_at_wall_clock": utc_now(), "clock": "sensor generated_at or explicit --since"})

    def ports(self):
        namespace = self.config["namespace"]
        forwards = [("client-api", "8080:8080"), ("auth", "8084:8084"), ("aggregator", "8083:8083"),
                    ("sensor-pantai", "18080:8080"), ("victoriametrics", "8428:8428"), ("jaeger", "16686:16686")]

        def forward(resource, mapping):
            return kube(self.config, "-n", namespace, "port-forward", resource, mapping, "--address=127.0.0.1")

        if self.runner.dry_run:
            for service, mapping in forwards:
                self.runner.run(forward("svc/" + service, mapping))
            return

        processes, last_pod = {}, {}
        busy_ports = set()
        discover = kube(self.config, "-n", namespace, "get", "endpointslices", "-o", "json", "--request-timeout=5s")
        print("Port forwards reconnect independently; Ctrl+C stops all six.", flush=True)
        try:
            while True:
                for service, process in list(processes.items()):
                    if process.poll() is not None:
                        del processes[service]
                        print(f"{service}: port forward ended; looking for a Ready pod.", file=sys.stderr)

                if len(processes) < len(forwards):
                    try:
                        output = subprocess.check_output(discover, cwd=ROOT, stderr=subprocess.PIPE, timeout=7)
                        slices = json.loads(output)["items"]
                    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                        print("Could not list EndpointSlices; retrying missing port forwards.", file=sys.stderr)
                        time.sleep(3)
                        continue

                    ready_pods = {}
                    for entry in slices:
                        service = entry["metadata"]["labels"].get("kubernetes.io/service-name")
                        for endpoint in entry.get("endpoints", []):
                            target = endpoint.get("targetRef", {})
                            if endpoint.get("conditions", {}).get("ready") is True and target.get("kind") == "Pod":
                                ready_pods.setdefault(service, set()).add(target["name"])

                    for service, mapping in forwards:
                        if service in processes or not ready_pods.get(service):
                            continue
                        port = int(mapping.split(":", 1)[0])
                        if not port_available(port):
                            if port not in busy_ports:
                                print(f"{service}: localhost port {port} is in use; waiting for it to become available.", file=sys.stderr)
                                busy_ports.add(port)
                            continue
                        busy_ports.discard(port)
                        pod = min(ready_pods[service], key=lambda name: (name == last_pod.get(service), name))
                        processes[service] = subprocess.Popen(forward("pod/" + pod, mapping), cwd=ROOT)
                        last_pod[service] = pod
                time.sleep(3)
        finally:
            for process in processes.values():
                if process.poll() is None:
                    process.terminate()
            for process in processes.values():
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()

    def capture(self):
        ns = self.config["namespace"]
        sources = {
            "notifier": (ns, "notifier", "notifier", "1h"),
            "tester": ("tester-agent", "tester-agent", "agent", "5m"),
            "aggregator": (ns, "aggregator", "aggregator", "5m"),
        }
        if self.runner.dry_run:
            for namespace, app, container, since in sources.values():
                self.runner.run(kube(self.config, "-n", namespace, "logs", "-f", "-l", "app=" + app,
                                     "-c", container, "--since=" + since))
            return
        self.evidence.mkdir(parents=True, exist_ok=True)
        window = self.evidence / "capture-window.json"
        if not window.exists():
            save_json(window, {"started_at": utc_now()})
        streams = {}
        last_line = {}

        def list_items(*args):
            command = kube(self.config, *args, "-o", "json", "--request-timeout=5s")
            return json.loads(subprocess.check_output(command, cwd=ROOT, stderr=subprocess.PIPE, timeout=7))["items"]

        def read_stream(key, process, prefix):
            label, _ = key
            with process.stdout, (self.evidence / (label + ".log")).open("ab", buffering=0) as output:
                for index, line in enumerate(process.stdout):
                    if index == 0 and line == last_line.get(key):
                        continue
                    last_line[key] = line
                    _, _, message = line.partition(b" ")
                    line = prefix + message
                    output.write(line)
                    if label == "tester":
                        print(line.decode(errors="replace").rstrip(), flush=True)

        def stop_stream(process, thread):
            if process.poll() is None:
                process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            thread.join()

        print("Capturing logs from Ready nodes; Tester Agent logs remain visible. Ctrl+C stops capture.", flush=True)
        with (self.evidence / "capture-errors.log").open("ab") as errors:
            try:
                self._capture_streams(sources, streams, last_line, list_items, read_stream, stop_stream, errors)
            finally:
                for stream in streams.values():
                    stop_stream(*stream)
                save_json(self.evidence / "capture-ended.json", {"finished_at": utc_now()})

    def _capture_streams(self, sources, streams, last_line, list_items, read_stream, stop_stream, errors):
        while True:
            try:
                online = {
                    node["metadata"]["name"] for node in list_items("get", "nodes")
                    if any(c["type"] == "Ready" and c["status"] == "True" for c in node["status"]["conditions"])
                }
                pods = {
                    namespace: list_items("-n", namespace, "get", "pods", "-l", "app in (notifier,aggregator,tester-agent)")
                    for namespace in {source[0] for source in sources.values()}
                }
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
                time.sleep(3)
                continue
            targets = {}
            for label, (namespace, app, container, lookback) in sources.items():
                for pod in pods[namespace]:
                    metadata = pod["metadata"]
                    if metadata.get("labels", {}).get("app") != app or metadata.get("deletionTimestamp"):
                        continue
                    if pod["spec"].get("nodeName") not in online:
                        continue
                    if any(c["name"] == container and "running" in c["state"]
                           for c in pod["status"].get("containerStatuses", [])):
                        targets[label, metadata["name"]] = (namespace, container, lookback)
            for key, stream in list(streams.items()):
                if key not in targets or stream[0].poll() is not None:
                    stop_stream(*stream)
                    del streams[key]
            for key, (namespace, container, lookback) in targets.items():
                if key in streams:
                    continue
                label, pod = key
                timestamp = last_line.get(key, b"").partition(b" ")[0]
                since = "--since-time=" + timestamp.decode() if timestamp else "--since=" + lookback
                command = kube(self.config, "-n", namespace, "logs", "-f", "pod/" + pod, "-c", container,
                               "--timestamps=true", "--tail=-1", since)
                process = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=errors)
                prefix = f"[pod/{pod}/{container}] ".encode() if label != "notifier" else b""
                thread = threading.Thread(target=read_stream, args=(key, process, prefix), daemon=True)
                streams[key] = (process, thread)
                thread.start()
            time.sleep(3)

    def runner_services(self):
        for name, selector, target, node_port in [("client-api-k6", "client-api", 8080, 32562), ("auth-k6", "auth", 8084, 31561)]:
            self.apply({"apiVersion": "v1", "kind": "Service", "metadata": {"name": name, "namespace": self.config["namespace"], "labels": {"purpose": "atlas-demo-load"}},
                        "spec": {"type": "NodePort", "selector": {"app": selector}, "ports": [{"port": target, "targetPort": target, "nodePort": node_port}]}})
        print("Runner endpoints:", self.config["runner_client_url"], self.config["runner_auth_url"])

    def load(self, args):
        environment = os.environ.copy()
        for name in ["MEDIA_CLIENT_ID", "MEDIA_CLIENT_SECRET", "FIELD_TEAM_CLIENT_ID", "FIELD_TEAM_CLIENT_SECRET"]:
            environment[name] = self.required(name)
        environment.update(BASE_URL=self.config["runner_client_url"], AUTH_URL=self.config["runner_auth_url"],
                           SCENARIO=args.scenario, DURATION=args.duration, THINK_TIME="0",
                           SUMMARY_JSON=str(self.evidence / ("load-" + args.scenario + ".json")))
        if args.vus is not None:
            environment["VUS"] = str(args.vus)
        if args.rate is not None:
            environment["RATE"] = str(args.rate)
        if not self.runner.dry_run:
            self.evidence.mkdir(parents=True, exist_ok=True)
        self.runner.run(["k6", "run", str(ROOT / "loadtest/m2.js")], env=environment, stream=True, timeout=3600)

    def field_report(self, repeat):
        saved = self.evidence / "field-report-payload.json"
        if repeat:
            if self.runner.dry_run:
                payload = {"report_id": "dry-run-repeat"}
            else:
                payload = json.loads(saved.read_text())
        else:
            payload = json.loads((ASSETS / "p3/field-report.json").read_text())
            payload["observed_at"] = utc_now()
            payload["report_id"] = "atlas-" + self.run_id + "-" + datetime.datetime.now(datetime.timezone.utc).strftime("%H%M%S%f")
            if not self.runner.dry_run:
                save_json(saved, payload)
        self.emit("field-report-response.json", self.request(self.config["client_url"], "/field-reports", token=self.login("FIELD_TEAM"), payload=payload))

    def prepare_rollout(self, tag):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", tag):
            raise ValueError("Invalid replacement image tag")
        image = "atlas/aggregator:" + tag
        archive = PRIVATE / ("aggregator-" + tag + ".tar")
        if not self.runner.dry_run:
            archive.parent.mkdir(parents=True, exist_ok=True)
        self.runner.run(["docker", "build", "-t", image, "-f", str(ROOT / "services/bnpb/aggregator/Dockerfile"), str(ROOT / "services/bnpb")], stream=True, timeout=3600)
        self.runner.run(["docker", "image", "save", "-o", str(archive), image])
        for node in self.config["nodes"]:
            remote = "/tmp/atlas-aggregator-" + tag + ".tar"
            self.runner.run(["scp", "-q", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", str(archive), node["ssh"] + ":" + remote])
            self.runner.run(["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", node["ssh"], "sudo k3s ctr -n k8s.io images import " + remote])
            self.runner.run(["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", node["ssh"], "rm -f -- " + remote])


def parser():
    value = argparse.ArgumentParser(description=__doc__)
    value.add_argument("--config", type=Path)
    value.add_argument("--run-id", default="demo")
    value.add_argument("--dry-run", action="store_true")
    commands = value.add_subparsers(dest="command", required=True)
    command = commands.add_parser("init-env")
    command.add_argument("--interactive", action="store_true", help="read token and exam keys with hidden prompts")
    command = commands.add_parser("status")
    command.add_argument("--live", action="store_true")
    for name in ["deploy", "configure-exam", "ports", "capture", "runner-services", "p3-list", "p3-replay", "export-satellite", "satellite-preflight", "p5-window", "error-budget", "scale-sequence"]:
        commands.add_parser(name)
    command = commands.add_parser("start-satellite")
    command.add_argument("--recording-started", action="store_true", required=True)
    command = commands.add_parser("exam")
    command.add_argument("problem", choices=["p1", "p2", "p3", "p5"])
    command.add_argument("--since")
    command = commands.add_parser("export-audit")
    command.add_argument("--source", required=True, choices=["BMKG", "PVMBG", "SATELIT", "SENSOR_PANTAI"])
    command = commands.add_parser("probe")
    command.add_argument("--source", choices=["BMKG", "PVMBG", "SATELIT", "SENSOR_PANTAI"])
    command = commands.add_parser("audit")
    command.add_argument("--source", choices=["BMKG", "PVMBG", "SATELIT", "SENSOR_PANTAI"], default="BMKG")
    command = commands.add_parser("p3-policy")
    command.add_argument("mode", choices=["before", "after"])
    command = commands.add_parser("field-report")
    command.add_argument("--repeat", action="store_true", help="resend the exact payload saved for this run ID")
    command = commands.add_parser("load")
    command.add_argument("scenario", choices=["sustained", "throughput", "rollout", "overload", "latency"])
    command.add_argument("--duration", default="150s")
    command.add_argument("--vus", type=int)
    command.add_argument("--rate", type=int)
    command = commands.add_parser("scale")
    command.add_argument("replicas", type=int, choices=range(1, 6))
    command = commands.add_parser("rollout")
    command.add_argument("tag")
    command = commands.add_parser("prepare-rollout")
    command.add_argument("tag")
    command = commands.add_parser("submit-video")
    command.add_argument("url")
    return value


def main():
    args = parser().parse_args()
    config = load_config(args.config)
    demo = Demo(config, Runner(args.dry_run), args.run_id)
    ns = config["namespace"]
    if args.command == "init-env":
        if args.dry_run:
            print("PLAN create/preserve .env.m2 and optionally read exam keys interactively")
            return
        helpers = runpy.run_path(str(ROOT / "scripts/deploy-k8s.py"), run_name="atlas_demo_environment")
        helpers["environment"](ROOT / ".env.m2")
        if args.interactive:
            tokens = {}
            for name, label in [("SATELLITE_TOKEN", "Satellite demo token"), ("SATELLITE_GROUP_TOKEN", "Satellite group token for video submission")]:
                token = getpass.getpass(label + " (Enter preserves existing): ").strip()
                if token:
                    tokens[name] = token
            if tokens:
                text = (ROOT / ".env.m2").read_text(encoding="utf-8-sig")
                lines = [line for line in text.splitlines() if line.partition("=")[0] not in tokens]
                lines.extend(f"{name}={value}" for name, value in tokens.items())
                write_private(ROOT / ".env.m2", "\n".join([*lines, ""]))
            for filename in ["pantai.key", "tester.key"]:
                key = getpass.getpass(filename + " from assistant email (Enter preserves existing): ")
                if key:
                    if not re.fullmatch(r"01-Atlas\.[A-Za-z0-9_-]+", key):
                        raise ValueError("Invalid exam key format")
                    write_private(PRIVATE / filename, key + "\n")
        print("Local environment ready. Status reports missing exam material without printing credentials.")
    elif args.command == "status":
        status = {"context": config["context"], "kubeconfig_present": KUBECONFIG.exists(),
                  "environment_present": (ROOT / ".env.m2").exists(), "exam_keys_present": all((PRIVATE / name).exists() for name in ["pantai.key", "tester.key"]),
                  "satellite_token_present": bool(demo.values.get("SATELLITE_TOKEN")),
                  "official_p1_dataset_present": (PRIVATE / "seismic_events.jsonl.gz").exists(),
                  "satellite_start_receipt_present": (PRIVATE / "satellite-start-state.json").exists(), "live_state": "not checked"}
        if args.live:
            status["pods"] = json.loads(demo.kubectl("-n", ns, "get", "pods", "-o", "json")) if not args.dry_run else {"dry_run": True}
            status["live_state"] = "queried" if not args.dry_run else "dry-run"
        print(json.dumps(status, indent=2))
    elif args.command == "deploy": demo.deploy()
    elif args.command == "configure-exam": demo.configure_exam()
    elif args.command == "ports": demo.ports()
    elif args.command == "capture": demo.capture()
    elif args.command == "runner-services": demo.runner_services()
    elif args.command == "satellite-preflight": demo.satellite_preflight()
    elif args.command == "p5-window": demo.p5_window()
    elif args.command == "start-satellite": demo.start_satellite()
    elif args.command == "exam": demo.exam(args.problem, args.since)
    elif args.command == "probe":
        path = "/hazards?limit=50" + ("&source=" + args.source if args.source else "")
        page = demo.request(config["client_url"], path, token=demo.login("FIELD_TEAM"))
        demo.emit("probe.json", page)
    elif args.command == "audit":
        demo.emit("audit-" + args.source + ".json", demo.request(config["audit_url"], "/internal/audit/checksum?source=" + args.source, token=demo.required("AUDIT_TOKEN")))
    elif args.command == "p3-list":
        demo.emit("p3-unprocessed.json", demo.request(config["client_url"], "/internal-ops/unprocessed?source=PVMBG&limit=10&include_raw=false", token=demo.login("INTERNAL_OPS")))
    elif args.command == "p3-replay":
        demo.emit("p3-replay.json", demo.request(config["client_url"], "/internal-ops/replay", token=demo.login("INTERNAL_OPS"), payload=json.loads((ASSETS / "p3/replay.json").read_text())))
    elif args.command == "p3-policy":
        policy = json.loads((ASSETS / ("p3/policy-" + args.mode + ".json")).read_text())
        demo.apply({"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "source-schema-policy", "namespace": ns}, "data": {"policy.json": json.dumps(policy)}})
        print("Policy applied. Wait for the projected file to update before replay; this command does not replay automatically.")
    elif args.command == "field-report": demo.field_report(args.repeat)
    elif args.command == "prepare-rollout": demo.prepare_rollout(args.tag)
    elif args.command in ("export-satellite", "export-audit"):
        source = "SATELIT" if args.command == "export-satellite" else args.source
        output = "p4-satellite.json" if args.command == "export-satellite" else f"audit-events-{source.lower()}.json"
        environment = os.environ.copy()
        environment.update(AUDIT_TOKEN=demo.required("AUDIT_TOKEN"), AUDIT_URL=config["audit_url"])
        demo.runner.run([sys.executable, str(ASSETS / "export-audit.py"), "--source", source, "--output", str(demo.evidence / output)], env=environment, stream=True)
    elif args.command == "error-budget":
        if args.dry_run:
            print("PLAN read p5-window.json/notifier.log and run scripts/error-budget.py")
            return
        state = json.loads((demo.evidence / "p5-window.json").read_text())
        environment = os.environ.copy()
        environment["PANTAI_AUTH_TOKEN"] = demo.required("PANTAI_AUTH_TOKEN")
        result = demo.runner.run([sys.executable, str(ROOT / "scripts/error-budget.py"), "--sensor", config["sensor_url"], "--since", state["since"]],
                                 data=(demo.evidence / "notifier.log").read_bytes(), env=environment)
        write_private(demo.evidence / "p5-error-budget.txt", result)
        print(result.decode(errors="replace"))
    elif args.command == "load":
        if not re.fullmatch(r"[1-9]\d*(s|m|h)", args.duration) or args.vus is not None and not 1 <= args.vus <= 10000 or args.rate is not None and args.rate < 1:
            raise ValueError("Use a positive duration, 1..10000 VUs, and a positive rate")
        demo.load(args)
    elif args.command == "scale":
        demo.kubectl("-n", ns, "scale", "deployment/aggregator", "--replicas=" + str(args.replicas))
        demo.kubectl("-n", ns, "rollout", "status", "deployment/aggregator", "--timeout=5m")
    elif args.command in ("scale-sequence", "rollout"):
        environment = os.environ.copy()
        environment["KUBECONFIG"] = str(KUBECONFIG)
        command = ["bash", str(ROOT / "loadtest/scale.sh"), "scale"]
        if args.command == "rollout":
            if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", args.tag):
                raise ValueError("Invalid replacement image tag")
            command = ["bash", str(ROOT / "loadtest/scale.sh"), "rollout", args.tag]
        demo.runner.run(command, env=environment, stream=True)
    elif args.command == "submit-video":
        from urllib.parse import urlparse
        url = urlparse(args.url)
        if url.scheme != "https" or url.hostname not in ("www.youtube.com", "youtube.com") or url.username or url.password:
            raise ValueError("Use the final HTTPS YouTube URL without a link shortener")
        token = demo.required("SATELLITE_GROUP_TOKEN")
        receipt = demo.request(SATELLITE, "/v1/video", token=token, payload={"url": args.url})
        demo.emit("video-submission.json", receipt)
        submitted = demo.request(SATELLITE, "/v1/video", token=token)
        demo.emit("video-submission-check.json", submitted)
        if not args.dry_run and (not receipt.get("received_at") or submitted.get("url") != args.url):
            raise RuntimeError("Video submission receipt or verified URL did not match")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Stopped foreground demo command.", file=sys.stderr)
    except (ValueError, RuntimeError, OSError, KeyError, subprocess.TimeoutExpired) as error:
        print("ERROR:", str(error), file=sys.stderr)
        raise SystemExit(1)
