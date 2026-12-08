"""Docker transaction validation. stdlib only; never deletes database volumes.

Run from any directory: python scripts/validation/run_docker_tests.py
Each bank case reinitializes the existing ten bank accounts, as kvbench does.
No other workloads should run concurrently. Run evidence is saved locally; validation sources are checked in.
"""
import argparse
import contextlib
import datetime as dt
import json
import inspect
import pathlib
import re
import subprocess
import sys
import time
import traceback
import urllib.parse
import urllib.request
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[2]
LOCAL = ROOT / ".local-tests"
COMPOSE = ["docker", "compose", "-f", "docker-compose.yml", "-f", "deploy/docker-compose.transactions.yml"]
KV = ["kv1", "kv2", "kv3"]
META = ["metadata", "metadata2", "metadata3"]
DEFAULT = ["kv-partition", "metadata-peer-crash", "kv-persistence", "metadata-persistence"]
ALL = ["baseline", "kv-leader-crash", "metadata-front-crash", "pending-owner-recovery", "topology-fencing", "backup-restore", "coordinator-crash-windows"] + DEFAULT


def timestamp_barrier(urls, timeout=18):
    """Wait through bounded election/forwarding errors; never hide API errors."""
    import json
    import time
    import urllib.error
    import urllib.request
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        for url in urls:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            request = urllib.request.Request(url + "/internal/timestamps/next", data=b"{}",
                                             headers={"Content-Type": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=min(2.5, remaining)) as response:
                    stamp = json.load(response)["timestamp"]
                if type(stamp) is not int or stamp <= 0:
                    raise ValueError("Invalid post-fault timestamp barrier")
                return stamp
            except urllib.error.HTTPError as error:
                if error.code not in (502, 503, 504):
                    raise
                last = error
            except (OSError, urllib.error.URLError) as error:
                last = error
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(0.5, remaining))
    raise TimeoutError(f"Surviving metadata replicas did not recover within {timeout}s: {last}")


def timestamp(value):
    # Docker emits RFC3339 nanoseconds; Python 3.10 accepts microseconds/offsets.
    value = re.sub(r"(\.\d{6})\d+", r"\1", value).replace("Z", "+00:00")
    return dt.datetime.fromisoformat(value)


def check_bank(data):
    """kvbench can exit zero for UNKNOWN/SKIPPED; check the actual evidence."""
    if data.get("correctness") != "OK":
        raise AssertionError(f"bank correctness={data.get('correctness')}: {data.get('details')}")
    match = re.search(r"(\d+) audits, (\d+) violations, (\d+) aborted transfers", data.get("details", ""))
    if not match:
        raise AssertionError("bank output is missing audit counts")
    audits, violations, aborted = map(int, match.groups())
    if audits == 0 or violations != 0 or data.get("ok", 0) <= aborted:
        raise AssertionError("insufficient audited transfer activity or a balance violation")
    # The bank's OK count includes aborts and insufficient-funds no-ops. Do not
    # mislabel OK-aborted as an exact committed-transfer count.
    return {"audits": audits, "violations": violations, "aborted_attempts": aborted,
            "completed_attempts": data["ok"], "request_errors": data.get("errors", 0)}


class Suite:
    def __init__(self, args):
        self.args = args
        self.run_dir = LOCAL / "runs" / (dt.datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:6])
        self.run_dir.mkdir(parents=True)
        self.log = (self.run_dir / "commands.log").open("a", encoding="utf-8")
        self.summary = {"runner_version": 12, "status": "RUNNING", "started": dt.datetime.now(dt.timezone.utc).isoformat(), "tests": [],
                        "limitations": ["Cold backup restoration, abandoned-owner abort recovery and endpoint failure are tested only when their scenarios are selected. Online topology changes and ownership transfer to commit are not implemented."]}
        import runpy
        self.summary["source"] = runpy.run_path(str(ROOT / "eval" / "provenance.py"))["capture"]("transactions")
        self.containers = {}
        self.sequence = 0

    def event(self, message):
        line = f"{dt.datetime.now().isoformat(timespec='seconds')} {message}"
        print(line, flush=True)
        self.log.write(line + "\n")
        self.log.flush()

    def save(self):
        (self.run_dir / "summary.json").write_text(json.dumps(self.summary, indent=2), encoding="utf-8")
        (LOCAL / "latest-run.txt").write_text(str(self.run_dir), encoding="utf-8")

    def command(self, argv, timeout=60, cwd=None, env=None, input_path=None):
        self.sequence += 1
        self.event("RUN " + subprocess.list2cmdline(argv))
        started = time.monotonic()
        # File redirection avoids waiting for inherited stdout/stderr pipe EOF
        # from Docker CLI/plugin descendants on Windows.
        stdout_path = self.run_dir / f"command-{self.sequence:04d}.stdout"
        stderr_path = self.run_dir / f"command-{self.sequence:04d}.stderr"
        with stdout_path.open("wb") as stdout, stderr_path.open("wb") as stderr, contextlib.ExitStack() as stack:
            stdin = stack.enter_context(open(input_path, "rb")) if input_path else None
            result = subprocess.run(argv, cwd=cwd or ROOT, stdin=stdin, stdout=stdout, stderr=stderr, timeout=timeout, env=env)
        stdout_text = stdout_path.read_text(encoding="utf-8", errors="replace")
        stderr_text = stderr_path.read_text(encoding="utf-8", errors="replace")
        self.log.write(stdout_text + stderr_text)
        self.log.flush()
        self.event(f"DONE exit={result.returncode} duration={time.monotonic()-started:.2f}s")
        if result.returncode:
            raise RuntimeError(f"Command failed ({result.returncode}): {argv}\n{stdout_text[-4000:]}\n{stderr_text[-4000:]}")
        return stdout_text.strip()

    def api(self, path, body=None):
        request = urllib.request.Request(self.args.metadata_url.rstrip("/") + path,
                                        data=None if body is None else json.dumps(body).encode(),
                                        headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=8) as response:
            return json.load(response)

    def wait(self, predicate, description, timeout=90):
        until, last = time.monotonic() + timeout, None
        while time.monotonic() < until:
            try:
                if predicate():
                    return
            except Exception as error:
                last = error
            time.sleep(1)
        raise TimeoutError(f"Timed out waiting for {description}; last error: {last}")

    def inspect(self, service):
        return json.loads(self.command(["docker", "inspect", self.containers[service]]))[0]

    def ready(self):
        for service in KV + META:
            if not self.inspect(service)["State"]["Running"]:
                return False
        ranges = self.api("/api/metadata/ranges")["ranges"]
        if len(ranges) != 2 or {r["id"] for r in ranges} != {1, 2}:
            raise RuntimeError("Suite requires the registered default two-range map")
        if any(not r["leaderId"] for r in ranges):
            return False
        # Exercise the read path as well as metadata liveness; no write probes.
        for key in ("b-acct-000", "x-acct-001"):
            self.balance(key)
        return True

    def preflight(self):
        self.command(["docker", "version"])
        config = json.loads(self.command(COMPOSE + ["config", "--format", "json"]))
        self.summary["project"] = config["name"]
        self.summary["source_images"] = {}
        for service in KV + META:
            ids = self.command(COMPOSE + ["ps", "-aq", service]).splitlines()
            if len(ids) != 1:
                raise RuntimeError(f"Expected one existing container for {service}; start the cluster first")
            self.containers[service] = ids[0]
            info = self.inspect(service)
            self.summary["source_images"][service] = info.get("Image", "unavailable")
            if info["Config"]["Labels"].get("com.docker.compose.project") != config["name"]:
                raise RuntimeError("Refusing to fault a container outside this Compose project")
            if "metadata-front-crash" in self.args.tests and service in KV:
                self.check_replica_environment(info)
            if "pending-owner-recovery" in self.args.tests and service in KV:
                if "KV_TXN_RECOVERY=true" not in info["Config"].get("Env", []):
                    raise RuntimeError("Rebuild/recreate KV containers with KV_TXN_RECOVERY=true first")
            if service in KV and any(name in self.args.tests for name in ("pending-owner-recovery","topology-fencing")):
                if "KV_TXN_TOPOLOGY_FENCING=true" not in info["Config"].get("Env", []):
                    raise RuntimeError("Rebuild/recreate KV containers with KV_TXN_TOPOLOGY_FENCING=true first")
        self.wait(self.ready, "healthy running cluster and readable bank accounts")
        self.event("Preflight passed. Bank cases reset only the ten existing benchmark accounts.")

    @staticmethod
    def check_replica_environment(info):
        values = dict(item.split("=", 1) for item in info["Config"].get("Env", []) if "=" in item)
        endpoints = {v.strip().rstrip("/") for v in values.get("KV_METADATA_URLS", "").split(",")}
        if not {"http://metadata2:8080", "http://metadata3:8080"}.issubset(endpoints):
            raise RuntimeError("Rebuild/recreate KV containers with KV_METADATA_URLS before the front-endpoint test")

    def front_outage_barrier(self):
        # Allocate AFTER the front has been killed. Later begins must have larger
        # timestamps, so queued pre-fault transactions cannot satisfy progress.
        # Run the same tested retry helper inside a surviving container. A first
        # 503/504 during election is not proof that failover cannot recover.
        probe = inspect.getsource(timestamp_barrier) + "\nprint(timestamp_barrier(['http://localhost:8080','http://metadata3:8080']))"
        value = self.command(["docker", "exec", self.containers["metadata2"], "python", "-c", probe], timeout=25)
        stamp = int(value)
        if stamp <= 0:
            raise AssertionError("Invalid post-fault timestamp barrier")
        return stamp

    def front_outage_progress(self, barrier):
        # Read-only evidence from a surviving replica, collected before healing.
        probe = ("import sqlite3,json; c=sqlite3.connect('file:/data/metadata.sqlite3?mode=ro',uri=True); "
                 f"records=[json.loads(r) for r, in c.execute('SELECT record FROM transactions')]; barrier={int(barrier)}; "
                 "done=[r for r in records if r['startTimestamp']>barrier and r['status']=='COMMITTED' "
                 "and set(r['participants'])==set(r['acknowledged'])]; "
                 "print(json.dumps({'new_fully_acknowledged_commits':len(done),'sample_transaction_ids':[r['txnId'] for r in done[:5]]}))")
        progress = json.loads(self.command(["docker", "exec", self.containers["metadata2"], "python", "-c", probe], timeout=15))
        if progress["new_fully_acknowledged_commits"] <= 0:
            raise AssertionError("No new fully acknowledged COMMITTED transaction while front metadata was down")
        return progress

    def balance(self, key):
        url = self.args.metadata_url.rstrip("/") + "/api/kv?key=" + urllib.parse.quote(key, safe="")
        with urllib.request.urlopen(url, timeout=15) as response:
            return int(response.read().decode())

    def balances(self):
        values = {(('b' if i % 2 == 0 else 'x') + f"-acct-{i:03}"): 0 for i in range(10)}
        for key in values:
            values[key] = self.balance(key)
        if sum(values.values()) != 1000 or any(v < 0 for v in values.values()):
            raise AssertionError(f"Invalid quiescent bank balances: {values}")
        return values

    def leader(self):
        # Never start a second Compose tools container while kvbench is running.
        # On Docker Desktop that startup can wait until the workload ends.
        result = self.api("/api/metadata/lookup?key=b-acct-000")
        descriptor = result.get("range", {})
        node = descriptor.get("leaderId")
        if descriptor.get("id") != 1 or type(node) is not int or node not in (1, 2, 3):
            raise RuntimeError(f"Invalid range-1 leader: {result}")
        return "kv" + str(node)

    def fault(self, name, target):
        """Return cleanup immediately; callers always execute it in finally."""
        cid = self.containers[target]
        if name != "kv-partition":
            def restore():
                if not self.inspect(target)["State"]["Running"]:
                    self.command(["docker", "start", cid])
            return (["docker", "kill", "--signal", "KILL", cid], restore)
        networks = self.inspect(target)["NetworkSettings"]["Networks"]
        matches = [(name, state) for name, state in networks.items()
                   if json.loads(self.command(["docker", "network", "inspect", name]))[0].get("Labels", {}).get("com.docker.compose.network") == "kvnet"]
        if len(matches) != 1:
            raise RuntimeError("Expected exactly one Compose kvnet connection")
        network, state = matches[0]
        aliases = list(dict.fromkeys([target] + (state.get("Aliases") or [])))
        def restore():
            current = self.inspect(target)["NetworkSettings"]["Networks"]
            if network not in current:
                command = ["docker", "network", "connect", "--ip", state["IPAddress"]]
                for alias in aliases:
                    command.extend(["--alias", alias])
                self.command(command + [network, cid])
        return (["docker", "network", "disconnect", network, cid], restore)

    def benchmark_state(self, name):
        return json.loads(self.command(["docker", "inspect", "--format", "{{json .State}}", name], timeout=15))

    def wait_benchmark(self, name, timeout):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            state = self.benchmark_state(name)
            if not state["Running"]:
                return state
            time.sleep(1)
        raise TimeoutError("Benchmark container did not finish before its deadline")

    def bank(self, name):
        bench_name = "txn-local-test-" + uuid.uuid4().hex[:12]
        output = self.run_dir / (name + ".json")
        # Detached launch returns immediately; no long-running docker/compose
        # client shares the controller's console or handles during fault actions.
        # Keep the temporary container until exit status and logs are collected.
        argv = COMPOSE + ["run", "--detach", "--no-deps", "-T", "--name", bench_name,
                          "--volume", self.run_dir.as_posix() + ":/test-results", "tools", "kvbench",
                          "--workload", "bank", "--duration", str(self.args.duration) + "s",
                          "--concurrency", "4", "--accounts", "10", "--op-timeout", "10s",
                          "--out", "/test-results/" + output.name]
        restore = None
        target = ("metadata" if name == "metadata-front-crash" else "metadata2" if name == "metadata-peer-crash"
                  else self.leader() if name != "baseline" else None)
        fault_command = None
        if target:
            fault_command, restore = self.fault(name, target)
        created, fault_evidence = False, None
        try:
            self.event("START DETACHED " + subprocess.list2cmdline(argv))
            self.command(argv)
            created = True
            if fault_command:
                # No Compose runs or attached Docker clients during this window.
                until = time.monotonic() + 14
                while time.monotonic() < until:
                    if not self.benchmark_state(bench_name)["Running"]:
                        raise RuntimeError("Benchmark exited before fault injection; inspect its log")
                    time.sleep(1)
                if name in ("kv-partition", "kv-leader-crash"):
                    target = self.leader()
                    fault_command, restore = self.fault(name, target)
                if not self.benchmark_state(bench_name)["Running"]:
                    raise RuntimeError("Benchmark ended before fault could be injected")
                fault_evidence = {"target": target, "requested": dt.datetime.now(dt.timezone.utc).isoformat()}
                self.event(f"FAULT {name}: {target}")
                self.command(fault_command, timeout=15)
                fault_evidence["applied"] = dt.datetime.now(dt.timezone.utc).isoformat()
                # Verify the fault actually happened, not merely that the CLI
                # returned zero, before marking this scenario as exercised.
                state = self.inspect(target)
                if name == "kv-partition":
                    if any(n.get("IPAddress") for n in state["NetworkSettings"]["Networks"].values()):
                        raise AssertionError("Target still has an active network after disconnect")
                elif state["State"]["Running"]:
                    raise AssertionError("Target still running after kill")
                if name == "metadata-front-crash":
                    fault_evidence["post_fault_timestamp_barrier"] = self.front_outage_barrier()
                    fault_evidence["barrier_observed"] = dt.datetime.now(dt.timezone.utc).isoformat()
                time.sleep(10)
                if name == "metadata-front-crash":
                    fault_evidence["progress_while_down"] = self.front_outage_progress(fault_evidence["post_fault_timestamp_barrier"])
                    if self.inspect(target)["State"]["Running"]:
                        raise AssertionError("Front metadata restarted before outage progress was measured")
                    fault_evidence["progress_observed"] = dt.datetime.now(dt.timezone.utc).isoformat()
                self.event(f"RESTORE {target}")
                restore()
                fault_evidence["restored"] = dt.datetime.now(dt.timezone.utc).isoformat()
            state = self.wait_benchmark(bench_name, self.args.duration + 120)
            if state.get("ExitCode") != 0:
                raise RuntimeError(f"Benchmark exited {state.get('ExitCode')}; inspect {name}.log")
            if fault_evidence:
                if not (timestamp(state["StartedAt"]) <= timestamp(fault_evidence["applied"]) < timestamp(state["FinishedAt"])):
                    raise AssertionError("Fault did not overlap the benchmark's running interval")
                if timestamp(fault_evidence["restored"]) >= timestamp(state["FinishedAt"]):
                    raise AssertionError("Benchmark ended before an after-healing observation window")
        finally:
            try:
                if restore:
                    restore()
            finally:
                if created:
                    try:
                        # After restoring the fault, allow in-flight transactions
                        # to settle even when a probe failed. Retain the original
                        # test failure, but collect a complete workload result.
                        try:
                            self.wait_benchmark(bench_name, self.args.duration + 120)
                        except Exception as error:
                            self.event("Benchmark did not settle after restoration: " + str(error))
                        logs = self.command(["docker", "logs", bench_name])
                        (self.run_dir / (name + ".log")).write_text(logs, encoding="utf-8")
                    finally:
                        # Only the UUID-named tools container created above.
                        self.command(["docker", "rm", "-f", bench_name])
        data = json.loads(output.read_text(encoding="utf-8"))
        evidence = check_bank(data)
        if name == "baseline" and evidence["request_errors"]:
            raise AssertionError("Fault-free baseline had request errors")
        self.wait(self.ready, "cluster recovery after workload")
        values = self.balances()
        if all(v == 100 for v in values.values()):
            raise AssertionError("INCONCLUSIVE: all accounts still 100; transfer activity not established")
        return {"bank": evidence, "balances": values, "fault_target": target,
                "fault_seconds": 10 if target else 0,
                "fault_events": fault_evidence,
                "note": "Request errors are recorded but allowed during injected faults; no balance violation is allowed."}

    def kv_persistence(self):
        before = self.balances()
        self.command(COMPOSE + ["restart"] + KV)
        self.wait(self.ready, "KV restart recovery")
        after = self.balances()
        if before != after:
            raise AssertionError(f"Restart changed balances: before={before}, after={after}")
        return {"before": before, "after": after, "total": sum(after.values())}

    def metadata_persistence(self):
        pick = ("import sqlite3,json; c=sqlite3.connect('file:/data/metadata.sqlite3?mode=ro',uri=True); "
                "print(next(t for t,r in c.execute('SELECT txn_id,record FROM transactions') "
                "if (j:=json.loads(r))['status']=='COMMITTED' and set(j['participants'])==set(j['acknowledged'])))")
        tid = self.command(COMPOSE + ["exec", "-T", "metadata", "python", "-c", pick]).strip()
        path = "/internal/transactions/status?txnId=" + urllib.parse.quote(tid, safe="")
        before = self.api(path)
        stamp_before = self.api("/internal/timestamps/next", {})["timestamp"]
        balances_before = self.balances()
        self.command(COMPOSE + ["restart"] + META)
        self.wait(self.ready, "metadata restart recovery")
        after = self.api(path)
        stamp_after = self.api("/internal/timestamps/next", {})["timestamp"]
        if before != after or not (0 < stamp_before < stamp_after):
            raise AssertionError("Journal record or timestamp ordering did not survive metadata restart")
        if self.balances() != balances_before:
            raise AssertionError("Balances changed during metadata-only restart")
        return {"record_before": before, "record_after": after,
                "timestamp_before": stamp_before, "timestamp_after": stamp_after}

    def pending_owner_recovery(self):
        before = self.balances()
        binary = self.run_dir / ("recovery-probe.exe" if sys.platform == "win32" else "recovery-probe")
        self.command(["go", "build", "-o", str(binary), str(ROOT / "scripts" / "validation" / "testdata" / "recovery_probe.go")], timeout=180)
        prefix = "lease-probe-" + uuid.uuid4().hex[:16]
        common = [str(binary), "--id", prefix, "--metadata-url", self.args.metadata_url]
        # Seed exits after Begin and 0/1/2 durable prepares without deciding or
        # renewing. This is owner-process loss, not a public coordinator kill.
        seeded = json.loads(self.command(common + ["--mode", "seed"], timeout=75))
        (self.run_dir / "pending-owner-seeded.json").write_text(json.dumps(seeded, indent=2), encoding="utf-8")
        records = []
        def recovered():
            records[:] = [self.api("/internal/transactions/status?txnId=" + urllib.parse.quote(item["record"]["txnId"], safe="")) for item in seeded]
            return all(r["status"] == "ABORTED" and r["commitTimestamp"] == 0 and set(r["participants"]) == set(r["acknowledged"]) for r in records)
        self.wait(recovered, "metadata lease expiry and durable participant abort acknowledgments", timeout=100)
        (self.run_dir / "pending-owner-recovered.json").write_text(json.dumps(records, indent=2), encoding="utf-8")
        verified = json.loads(self.command(common + ["--mode", "verify"], timeout=75))
        after = self.balances()
        if before != after:
            raise AssertionError("Recovery probe changed unrelated bank balances")
        return {"seeded": seeded, "recovered": records, "verified": verified,
                "bank_balances_preserved": True,
                "note": "Owner process exited after 0/1/2 prepares; no public KV coordinator process was killed. Late commit/prepare rejected; new cross-range writes succeeded; probe keys deleted."}

    def clone_api(self, restored, path, body=None, raw=False):
        # Execute HTTP inside the isolated clone; no host ports are published.
        probe = ("import urllib.request,json; "
                 f"r=urllib.request.Request('http://localhost:8080'+{path!r}, "
                 f"data={None if body is None else json.dumps(body).encode()!r}, "
                 "headers={'Content-Type':'application/json'}); "
                 "v=urllib.request.urlopen(r,timeout=12).read().decode(); "
                 f"print(json.dumps(v if {raw!r} else json.loads(v)))")
        return json.loads(self.command(["docker", "exec", restored["containers"]["metadata"], "python", "-c", probe], timeout=20))

    def stop_restore(self, restored):
        """Stop only IDs positively owned by this restore; retain all resources."""
        ids = []
        for service, cid in restored.get("containers", {}).items():
            info = json.loads(self.command(["docker", "inspect", cid]))[0]
            actual = info["Id"]
            if (not restored.get("owner") or service not in KV + META or
                info["Config"]["Labels"].get("kvbackup.restore") != restored["owner"] or
                any(actual.startswith(source) or source.startswith(actual) for source in self.containers.values())):
                raise RuntimeError("Refusing to stop a container not owned by this isolated restore")
            ids.append(actual)
        if ids:
            self.command(["docker", "stop", "--time", "15"] + ids, timeout=120)

    def backup_restore(self):
        token = uuid.uuid4().hex[:12]
        binary = self.run_dir / ("kvbackup.exe" if sys.platform == "win32" else "kvbackup")
        directory = ROOT / ".local-backups" / ("snapshot-" + token)
        target = "kvrestore-" + token
        key = "b-backup-" + token
        self.command(["go", "build", "-o", str(binary), "./cmd/kvbackup"], timeout=180)
        self.command(COMPOSE + ["run", "--rm", "-T", "tools", "kvctl", "put", key, "before-backup"], timeout=60)
        pick = ("import sqlite3,json; c=sqlite3.connect('file:/data/metadata.sqlite3?mode=ro',uri=True); "
                "print(next(t for t,r in c.execute('SELECT txn_id,record FROM transactions') "
                "if (j:=json.loads(r))['status']=='COMMITTED' and set(j['participants'])==set(j['acknowledged'])))")
        tid = self.command(COMPOSE + ["exec", "-T", "metadata", "python", "-c", pick]).strip()
        journal_path = "/internal/transactions/status?txnId=" + urllib.parse.quote(tid, safe="")
        balances_before = self.balances()
        journal_before = self.api(journal_path)
        stamp_before = self.api("/internal/timestamps/next", {})["timestamp"]
        (self.run_dir / "backup-before.json").write_text(json.dumps({"balances": balances_before, "journal": journal_before,
            "timestamp": stamp_before, "sentinel_key": key}, indent=2), encoding="utf-8")
        self.event("Cold backup will briefly stop all six source containers, then resume them")
        manifest = json.loads(self.command([str(binary), "create", "--out", str(directory), "--timeout", "8m"], timeout=650))
        self.wait(self.ready, "source recovery after cold backup")
        if self.balances() != balances_before:
            raise AssertionError("Cold backup changed source balances")
        self.command([str(binary), "verify", "--dir", str(directory)], timeout=180)
        # A value changed AFTER backup must differ in the clone, proving the
        # clone reads restored volumes rather than reaching the live source.
        self.command(COMPOSE + ["run", "--rm", "-T", "tools", "kvctl", "put", key, "after-backup"], timeout=60)
        def source_value():
            url = self.args.metadata_url.rstrip("/") + "/api/kv?key=" + key
            with urllib.request.urlopen(url, timeout=15) as response:
                return response.read().decode()
        if source_value() != "after-backup":
            raise AssertionError("Source sentinel update was not readable")
        restored = {}
        restore_stdout = self.run_dir / f"command-{self.sequence + 1:04d}.stdout"
        try:
            try:
                restored = json.loads(self.command([str(binary), "restore", "--dir", str(directory), "--target", target,
                    "--start", "--timeout", "8m"], timeout=650))
            finally:
                # The CLI prints partial IDs even on failure. Preserve them and
                # stop positively owned clones if a later check fails.
                if not restored and restore_stdout.exists():
                    try:
                        restored = json.loads(restore_stdout.read_text(encoding="utf-8"))
                    except ValueError:
                        self.event("No parseable partial restore result; inspect retained Docker resources")
                (self.run_dir / "backup-restore-resources.json").write_text(json.dumps(restored, indent=2), encoding="utf-8")
            if set(restored["containers"]) != set(KV + META) or not restored["started"]:
                raise AssertionError("Restore did not start six fresh clones")
            source_volumes = {s["sourceVolume"] for s in manifest["services"]}
            if source_volumes.intersection(restored["volumes"].values()):
                raise AssertionError("Restore reused source volumes")
            for service, cid in restored["containers"].items():
                info = json.loads(self.command(["docker", "inspect", cid]))[0]
                if (info["Config"]["Labels"].get("kvbackup.restore") != restored["owner"] or
                    info["HostConfig"].get("PortBindings") or
                    set(info["NetworkSettings"]["Networks"]) != {restored["network"]} or
                    any(m.get("Name") in source_volumes for m in info["Mounts"])):
                    raise AssertionError("Clone is not an isolated restore")
            def clone_ready():
                ranges = self.clone_api(restored, "/api/metadata/ranges")["ranges"]
                if {r["id"] for r in ranges} != {1, 2} or any(not r["leaderId"] for r in ranges):
                    return False
                return self.clone_api(restored, "/api/kv?key=" + key, raw=True) == "before-backup"
            self.wait(clone_ready, "isolated restored cluster and pre-backup sentinel", timeout=100)
            balances_after = {k: int(self.clone_api(restored, "/api/kv?key=" + urllib.parse.quote(k, safe=""), raw=True)) for k in balances_before}
            journal_after = self.clone_api(restored, journal_path)
            stamp_after = self.clone_api(restored, "/internal/timestamps/next", {})["timestamp"]
            if balances_after != balances_before or journal_after != journal_before or not (0 < stamp_before < stamp_after):
                raise AssertionError("Restored balances, journal or timestamp ordering differ")
            self.command(["docker", "exec", restored["containers"]["kv1"], "kvctl", "--addrs",
                "kv1:7000,kv2:7000,kv3:7000", "--timeout", "15s", "put", key, "clone-only"], timeout=30)
            if self.clone_api(restored, "/api/kv?key=" + key, raw=True) != "clone-only":
                raise AssertionError("Restored cluster did not commit a new write")
            if source_value() != "after-backup" or self.balances() != balances_before:
                raise AssertionError("Clone activity altered source state")
            evidence = {"backup_directory": str(directory), "restore": restored, "balances_before": balances_before,
                "balances_restored": balances_after, "record_before": journal_before, "record_restored": journal_after,
                "timestamp_before": stamp_before, "timestamp_restored_next": stamp_after,
                "sentinel_key": key, "sentinel_source": "after-backup", "sentinel_clone_at_restoration": "before-backup",
                "sentinel_clone_after_new_write": "clone-only",
                "source_unchanged_by_clone": True, "note": "Cold all-six-volume backup; independent clone on fresh volumes/network, no published ports. Backup and clone resources retained; clones stopped after verification."}
        finally:
            try:
                for service, cid in restored.get("containers", {}).items():
                    logs = self.command(["docker", "logs", "--tail", "100", cid], timeout=20)
                    (self.run_dir / ("restored-" + service + ".log")).write_text(logs, encoding="utf-8")
            finally:
                self.stop_restore(restored)
        self.wait(self.ready, "source still healthy after isolated restore")
        evidence["clone_containers_stopped"] = True
        return evidence

    def coordinator_crash_windows(self):
        import runpy
        return runpy.run_path(str(pathlib.Path(__file__).with_name("crash_windows.py")))["run"](self)

    def topology_fencing(self):
        # Read-only audit. Structural changes are exercised through the real
        # metadata state machine in unit tests, never attempted on user volumes.
        pins = self.api("/internal/transactions/topology")
        if pins.get("policy") != "retained-history" or pins.get("onlineChangesSupported") is not False or not {1,2}.issubset(set(pins.get("pinnedRangeIds",[]))):
            raise AssertionError("Expected retained-history pins for both bank ranges")
        descriptors = []
        for rid, key in [(1,"b-acct-000"),(2,"x-acct-001")]:
            route = self.api("/api/metadata/lookup?key="+key)["range"]
            with urllib.request.urlopen(f"http://localhost:8081/_range/metadata?rangeId={rid}", timeout=10) as response:
                local = json.load(response)
            if (route["id"] != rid or local["rangeId"] != rid or (route.get("startKey") or "") != (local.get("startKey") or "") or
                (route.get("endKey") or "") != (local.get("endKey") or "") or
                sorted(route["replicaIds"]) != sorted(replica["nodeId"] for replica in local["replicas"])):
                raise AssertionError("Metadata and physical range descriptor differ")
            descriptors.append({"metadata":route,"local":local})
        return {"pins":pins,"descriptors":descriptors,"balances":self.balances(),
                "note":"Read-only topology audit. No physical split/move or structural metadata command was issued; those rejection cases are tested in the metadata state machine."}

    def diagnostics(self, name):
        try:
            logs = self.command(COMPOSE + ["logs", "--no-color", "--tail", "150"], timeout=40)
            (self.run_dir / (name + "-cluster.log")).write_text(logs, encoding="utf-8")
        except Exception as error:
            self.event("Could not collect cluster logs: " + str(error))

    def run(self):
        self.save()
        try:
            if self.args.check_metadata:
                self.command([sys.executable, "-m", "unittest", "discover", "-s", "tests", "-p", "test_transaction*.py"],
                             cwd=ROOT / "2-SharingAndMetadata", timeout=120)
                self.summary["metadata_checks"] = "PASS"
                self.save()
            if self.args.check_go:
                self.command(["go", "test", "./...", "-timeout=120s"], timeout=180)
                self.command(["go", "vet", "./..."], timeout=120)
                if "coordinator-crash-windows" in self.args.tests:
                    self.command(["go", "test", "-tags", "txncrashtest", "./server", "-run", "TestPublicCoordinatorCrashBarriers", "-count=1", "-timeout=90s"], timeout=120)
                    self.command(["go", "vet", "-tags", "txncrashtest", "./transactions", "./server"], timeout=120)
                    self.summary["crash_barrier_checks"] = "PASS"
                self.summary["go_checks"] = "PASS"
                self.save()
            if self.args.rebuild:
                self.command(COMPOSE + ["up", "-d", "--build"], timeout=300)
                self.summary["rebuilt"] = True
                self.save()
            self.preflight()
            for index, name in enumerate(self.args.tests):
                entry = {"name": name, "status": "RUNNING", "started": dt.datetime.now(dt.timezone.utc).isoformat()}
                self.summary["tests"].append(entry)
                self.save()
                try:
                    self.wait(self.ready, "cluster before scenario")
                    evidence = (self.kv_persistence() if name == "kv-persistence" else
                                self.backup_restore() if name == "backup-restore" else
                                self.coordinator_crash_windows() if name == "coordinator-crash-windows" else
                                self.topology_fencing() if name == "topology-fencing" else
                                self.pending_owner_recovery() if name == "pending-owner-recovery" else
                                self.metadata_persistence() if name == "metadata-persistence" else self.bank(name))
                    entry.update(status="PASS", evidence=evidence)
                    self.event("PASS " + name)
                except BaseException as error:
                    entry.update(status="CANCELLED" if isinstance(error, KeyboardInterrupt) else "FAIL", error=str(error), traceback=traceback.format_exc())
                    self.event(entry["status"] + " " + name + ": " + str(error))
                    self.diagnostics(name)
                    for skipped in self.args.tests[index + 1:]:
                        self.summary["tests"].append({"name": skipped, "status": "NOT_RUN", "reason": "Stopped after previous failure"})
                    raise
                finally:
                    entry["finished"] = dt.datetime.now(dt.timezone.utc).isoformat()
                    self.save()
            self.summary["status"] = "PASS"
            return 0
        except BaseException as error:
            self.summary.update(status="CANCELLED" if isinstance(error, KeyboardInterrupt) else "FAIL", error=str(error))
            return 130 if isinstance(error, KeyboardInterrupt) else 1
        finally:
            self.summary["finished"] = dt.datetime.now(dt.timezone.utc).isoformat()
            self.save()
            self.event("Evidence: " + str(self.run_dir))
            self.log.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tests", default=",".join(DEFAULT), help="comma-separated scenarios, or all")
    parser.add_argument("--duration", type=int, default=60, help="bank duration in seconds; minimum 40")
    parser.add_argument("--metadata-url", default="http://localhost:18080")
    parser.add_argument("--check-go", action="store_true", help="run full Go tests and vet before Docker tests")
    parser.add_argument("--check-metadata", action="store_true", help="run metadata transaction/Raft tests before Docker tests")
    parser.add_argument("--rebuild", action="store_true", help="rebuild/recreate the cluster using existing volumes before tests")
    parser.add_argument("--plan", action="store_true", help="show planned work without contacting Docker")
    args = parser.parse_args()
    args.tests = ALL if args.tests == "all" else args.tests.split(",")
    if args.duration < 40 or not args.tests or any(name not in ALL for name in args.tests):
        parser.error("duration must be >=40 and tests must be known scenario names: " + ",".join(ALL))
    if args.plan:
        print(json.dumps({"tests": args.tests, "bank_duration_seconds": args.duration,
                          "check_go": args.check_go, "rebuild": args.rebuild,
                          "check_metadata": args.check_metadata,
                          "fault_down_seconds": 10, "results": str(LOCAL / 'runs'),
                          "volumes_deleted": False}, indent=2))
        return 0
    # A single local runner at a time; never overwrite evidence from another run.
    LOCAL.mkdir(exist_ok=True)
    lock = LOCAL / "active.lock"
    try:
        handle = lock.open("x", encoding="utf-8")
    except FileExistsError:
        parser.error("active.lock exists: another run may be active; inspect before removing it")
    try:
        with handle:
            handle.write(dt.datetime.now(dt.timezone.utc).isoformat())
        if (LOCAL / "maintenance.lock").exists():
            parser.error("A maintenance migration is active; do not inject faults concurrently")
        return Suite(args).run()
    finally:
        lock.unlink(missing_ok=True)


if __name__ == "__main__":
    sys.exit(main())
