"""Exact public coordinator hard-kill windows on a disposable restored clone."""
import json
import os
import pathlib
import subprocess
import sys
import tarfile
import time
import urllib.parse
import uuid

POINTS = ("after-first-prepare", "after-prepared", "after-decision", "after-first-finish")


def normalized_bindings(bindings):
    """Metadata null and Go empty strings both mean an unbounded range edge."""
    normalized = []
    for binding in bindings:
        item = dict(binding)
        for edge in ("startKey", "endKey"):
            value = item.get(edge)
            if value is not None and not isinstance(value, str):
                raise AssertionError("Invalid range boundary type")
            item[edge] = "" if value is None else value
        normalized.append(item)
    return normalized


def check_isolation(suite, restored, manifest):
    sources = {s["sourceVolume"] for s in manifest["services"]}
    if set(restored["containers"]) != {"kv1", "kv2", "kv3", "metadata", "metadata2", "metadata3"}:
        raise AssertionError("Restore must supply all six clone IDs")
    if sources.intersection(restored["volumes"].values()):
        raise AssertionError("Clone reused a source volume")
    for service, cid in restored["containers"].items():
        info = json.loads(suite.command(["docker", "inspect", cid]))[0]
        if (not restored.get("owner") or info["Config"]["Labels"].get("kvbackup.restore") != restored["owner"] or
            any(info["Id"].startswith(source) or source.startswith(info["Id"]) for source in suite.containers.values()) or
            info["State"]["Running"] or info["HostConfig"].get("PortBindings") or
            set(info["NetworkSettings"]["Networks"]) != {restored["network"]} or
            len(info["Mounts"]) != 1 or info["Mounts"][0].get("Name") != restored["volumes"][service] or
            info["Mounts"][0].get("Destination") != "/data" or
            info["HostConfig"]["RestartPolicy"]["Name"] not in ("", "no")):
            raise AssertionError("Refusing to instrument a container outside a stopped isolated clone")


def run(suite):
    root = pathlib.Path(__file__).resolve().parents[2]
    probes = root / "scripts" / "validation" / "testdata"
    token = uuid.uuid4().hex[:12]
    backup = suite.run_dir / ("kvbackup.exe" if sys.platform == "win32" else "kvbackup")
    node, helper = suite.run_dir / "kvnode-crash-linux", suite.run_dir / "crash-probe-linux"
    suite.command(["go", "build", "-o", str(backup), "./cmd/kvbackup"], timeout=180)
    source = json.loads(suite.command(["docker", "inspect", suite.containers["kv1"]]))[0]
    image = json.loads(suite.command(["docker", "image", "inspect", source["Image"]]))[0]
    if image["Os"] != "linux" or image["Architecture"] not in ("amd64", "arm64"):
        raise RuntimeError("Crash tests require a linux amd64/arm64 Docker engine")
    env = dict(os.environ, GOOS="linux", GOARCH=image["Architecture"], CGO_ENABLED="0")
    suite.command(["go", "build", "-tags", "txncrashtest", "-o", str(node), "./cmd/kvnode"], env=env, timeout=180)
    suite.command(["go", "build", "-o", str(helper), str(probes / "coordinator_crash_probe.go")], env=env, timeout=180)
    before = suite.balances()
    directory = root / ".local-backups" / ("crash-snapshot-" + token)
    suite.event("Cold capture briefly stops/resumes the source; all hard kills target a fresh isolated clone")
    manifest = json.loads(suite.command([str(backup), "create", "--out", str(directory), "--timeout", "8m"], timeout=650))
    suite.wait(suite.ready, "source resumed after cold capture")
    for service in manifest["services"]:
        if service["name"].startswith("kv") and not {"KV_TXN_RECOVERY=true", "KV_TXN_TOPOLOGY_FENCING=true"}.issubset(service["environment"]):
            raise RuntimeError("Source recipe needs owned recovery and topology fencing enabled")
    restored = {}
    results = []
    restore_stdout = suite.run_dir / f"command-{suite.sequence + 1:04d}.stdout"
    try:
        try:
            restored = json.loads(suite.command([str(backup), "restore", "--dir", str(directory), "--target", "kvcrash-" + token, "--timeout", "8m"], timeout=650))
        finally:
            if not restored and restore_stdout.exists():
                try:
                    restored = json.loads(restore_stdout.read_text(encoding="utf-8"))
                except ValueError:
                    suite.event("No parseable restore IDs; inspect retained resources")
            (suite.run_dir / "crash-clone-resources.json").write_text(json.dumps(restored, indent=2), encoding="utf-8")
        check_isolation(suite, restored, manifest)
        # Explicit tar modes avoid Windows docker-cp executable-bit differences.
        bundle = suite.run_dir / "crash-binaries.tar"
        with tarfile.open(bundle, "w") as archive:
            for path, name in ((node, "usr/local/bin/kvnode"), (helper, "tmp/crash-probe")):
                info = archive.gettarinfo(str(path), arcname=name)
                info.mode = 0o755
                with path.open("rb") as stream:
                    archive.addfile(info, stream)
        for service in ("kv1", "kv2", "kv3"):
            suite.command(["docker", "cp", "-", restored["containers"][service] + ":/"], input_path=bundle)
        suite.command(["docker", "start"] + list(restored["containers"].values()), timeout=90)
        def probe(mode, tid, point="", expected="COMMITTED", timeout=25):
            return json.loads(suite.command(["docker", "exec", restored["containers"]["kv2"], "/tmp/crash-probe", "--mode", mode,
                "--id", tid, "--point", point, "--expected", expected, "--target", "kv2:7000"], timeout=timeout))
        suite.wait(lambda: bool(probe("seed", "warmup-" + token)), "instrumented clone quorum", timeout=100)
        clone_before = {k: int(suite.clone_api(restored, "/api/kv?key=" + urllib.parse.quote(k), raw=True)) for k in before}
        if clone_before != before:
            raise AssertionError("Clone did not preserve original balances")
        for index, point in enumerate(POINTS):
            tid = f"crash-{token}-{index}"
            want = "ABORTED" if index < 2 else "COMMITTED"
            probe("seed", tid)
            marker = "/tmp/" + tid + ".ready"
            control = suite.run_dir / (tid + "-control.json")
            control.write_text(json.dumps(dict(txnId=tid, point=point, marker=marker)), encoding="utf-8")
            for service in ("kv1", "kv2", "kv3"):
                suite.command(["docker", "cp", str(control), restored["containers"][service] + ":/tmp/kv-txn-crash.new"])
                suite.command(["docker", "exec", restored["containers"][service], "mv", "/tmp/kv-txn-crash.new", "/tmp/kv-txn-crash.json"])
            argv = ["docker", "exec", restored["containers"]["kv2"], "/tmp/crash-probe", "--mode", "crash", "--id", tid, "--target", "kv1:7000"]
            suite.event("RUN async " + subprocess.list2cmdline(argv))
            with (suite.run_dir / (tid + "-rpc.stdout")).open("wb") as out, (suite.run_dir / (tid + "-rpc.stderr")).open("wb") as err:
                process = subprocess.Popen(argv, cwd=root, stdout=out, stderr=err)
                try:
                    observed = {}
                    def paused():
                        observed.update(json.loads(suite.command(["docker", "exec", restored["containers"]["kv1"], "cat", marker])))
                        return True
                    suite.wait(paused, "public coordinator crash marker " + point, timeout=15)
                    if observed["point"] != point or observed["record"]["txnId"] != tid:
                        raise AssertionError("Wrong or stale crash marker")
                    physical = probe("inspect", tid, point)
                    if process.poll() is not None:
                        raise AssertionError("RPC ended before the coordinator hard kill")
                    suite.command(["docker", "kill", "--signal", "KILL", restored["containers"]["kv1"]])
                    state = json.loads(suite.command(["docker", "inspect", restored["containers"]["kv1"]]))[0]["State"]
                    if state["Running"] or state["ExitCode"] != 137:
                        raise AssertionError("Coordinator did not exit via SIGKILL")
                    if process.wait(timeout=25) != 0:
                        raise AssertionError("Public RPC probe failed unexpectedly")
                finally:
                    if process.poll() is None:
                        process.terminate()
                        process.wait(timeout=15)
            rpc = json.loads((suite.run_dir / (tid + "-rpc.stdout")).read_text(encoding="utf-8"))
            if "Unavailable" not in rpc.get("rpc_error", ""):
                raise AssertionError("Expected a disconnected public RPC from SIGKILL, not a deadline or successful response")
            if point == "after-first-finish":
                # Workers remain paused for this transaction on the survivors.
                # A public snapshot must resolve the durable decision itself.
                suite.wait(lambda: bool(probe("audit", tid, expected=want)), "atomic snapshot with coordinator down", timeout=45)
            # The after-decision case deliberately does NOT read first: automatic
            # delivery must finish both prepared ranges without read assistance.
            # Remove survivor controls to allow automatic recovery/expiry abort.
            for service in ("kv2", "kv3"):
                suite.command(["docker", "exec", restored["containers"][service], "rm", "/tmp/kv-txn-crash.json"])
            records = []
            def recovered():
                r = suite.clone_api(restored, "/internal/transactions/status?txnId=" + tid)
                records[:] = [r]
                return r["status"] == want and set(r["acknowledged"]) == {1, 2}
            suite.wait(recovered, "explicit terminal outcome and both acknowledgments with coordinator down", timeout=110)
            initial = physical["record"]
            terminal = records[0]
            (suite.run_dir / (tid + "-recovery.json")).write_text(
                json.dumps(dict(initial=initial, terminal=terminal), indent=2), encoding="utf-8")
            for name in ("txnId", "requestHash", "startTimestamp", "ownerToken", "participants", "participantRanges"):
                before_field, after_field = initial[name], terminal[name]
                if name == "participantRanges":
                    before_field, after_field = normalized_bindings(before_field), normalized_bindings(after_field)
                if after_field != before_field:
                    raise AssertionError("Recovery changed immutable field " + name)
            if (want == "ABORTED" and terminal["commitTimestamp"] != 0) or (want == "COMMITTED" and terminal["commitTimestamp"] != initial["commitTimestamp"]):
                raise AssertionError("Recovery changed the durable decision timestamp")
            verified = probe("verify", tid, expected=want)
            probe("audit", tid, expected=want)
            # Restart the killed process with its original clone volume, disarm
            # before retrying the request through that restarted public endpoint.
            suite.command(["docker", "start", restored["containers"]["kv1"]])
            suite.command(["docker", "exec", restored["containers"]["kv1"], "rm", "/tmp/kv-txn-crash.json"])
            suite.wait(lambda: bool(json.loads(suite.command(["docker", "exec", restored["containers"]["kv2"], "/tmp/crash-probe", "--mode", "verify", "--id", tid, "--expected", want, "--target", "kv1:7000"]))), "same-ID retry through restarted coordinator", timeout=60)
            probe("rewrite", tid)
            entry = dict(point=point, marker=observed, physical_at_pause=physical, killed_state=state, rpc=rpc,
                         recovered=terminal, verified=verified, coordinator_restarted=True, new_writes_succeeded=True,
                         resolution="public-snapshot" if point=="after-first-finish" else "background-delivery")
            results.append(entry)
            (suite.run_dir / "crash-window-results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
            suite.event("PASS crash window " + point)
        clone_after = {k: int(suite.clone_api(restored, "/api/kv?key=" + urllib.parse.quote(k), raw=True)) for k in before}
        if clone_after != before or suite.balances() != before:
            raise AssertionError("Crash tests changed unrelated source/clone bank balances")
    finally:
        try:
            for service, cid in restored.get("containers", {}).items():
                logs = suite.command(["docker", "logs", "--tail", "150", cid], timeout=20)
                (suite.run_dir / ("crash-clone-" + service + ".log")).write_text(logs, encoding="utf-8")
        finally:
            suite.stop_restore(restored)
    suite.wait(suite.ready, "source still healthy")
    return dict(windows=results, restore=restored, backup_directory=str(directory),
                source_balances_unchanged=True, clone_balances_unchanged=True, clone_containers_stopped=True,
                note="Test-tagged nodes on six fresh clone volumes. Actual public RPCs and SIGKILLs; no source hard kills. All clone resources retained.")
