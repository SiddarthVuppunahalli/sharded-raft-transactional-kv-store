"""Maintenance split/placement migration into a fresh, isolated deployment.

Pause all clients and administrative operations before --run. On success the
source stays stopped; cutover is explicit. On failure the destination is stopped
before source recovery. No database volume is deleted or overwritten.
"""
import argparse
import base64
import datetime
import json
import pathlib
import re
import runpy
import subprocess
import sys
import time
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[2]
SOURCE = ["docker", "compose", "-f", "docker-compose.yml", "-f", "deploy/docker-compose.transactions.yml"]
KV = ["kv1", "kv2", "kv3"]
META = ["metadata", "metadata2", "metadata3"]


def validate_layout(layout):
    if not isinstance(layout, list) or not layout:
        raise ValueError("Layout must contain ranges")
    seen, previous = set(), None
    for index, r in enumerate(sorted(layout, key=lambda r: r.get("startKey") or "")):
        if set(r) != {"id", "startKey", "endKey", "replicaIds"}:
            raise ValueError("Layout requires exactly id/startKey/endKey/replicaIds")
        rid, start, end, members = r["id"], r["startKey"], r["endKey"], r["replicaIds"]
        if type(rid) is not int or rid <= 0 or rid in seen:
            raise ValueError("Invalid/duplicate range ID")
        if not isinstance(start, str) or not isinstance(end, str) or (end and start >= end):
            raise ValueError("Invalid boundaries")
        if (not isinstance(members, list) or not members or
                any(type(i) is not int or i <= 0 for i in members) or len(set(members)) != len(members)):
            raise ValueError("Invalid replica set")
        if (index == 0 and start != "") or (index and (previous == "" or start != previous)):
            raise ValueError("Layout has a gap/overlap")
        previous = end
        seen.add(rid)
    if previous != "":
        raise ValueError("Layout must cover the full keyspace")
    return sorted(layout, key=lambda r: r["startKey"])


def placement(layout, entries):
    by_range, by_node = {}, {}
    for r in layout:
        owned = [e for e in entries if e["key"] >= r["startKey"] and (not r["endKey"] or e["key"] < r["endKey"])]
        size = sum(len(e["key"].encode()) + len(base64.b64decode(e["value"] or "", validate=True)) for e in owned)
        by_range[str(r["id"])] = dict(keys=len(owned), logical_bytes=size, replicas=r["replicaIds"])
        for node in r["replicaIds"]:
            counts = by_node.setdefault(str(node), dict(keys=0, logical_bytes=0, ranges=[]))
            counts["keys"] += len(owned)
            counts["logical_bytes"] += size
            counts["ranges"].append(r["id"])
    return dict(ranges=by_range, nodes=by_node)


def describe_changes(source, destination):
    children = {r["id"]: [] for r in source}
    moved = []
    for target in destination:
        parent = next((r for r in source if target["startKey"] >= r["startKey"] and
            (not r["endKey"] or (target["endKey"] and target["endKey"] <= r["endKey"]))), None)
        if parent is None:
            raise ValueError("Destination merges/crosses source boundaries; this driver supports splits and placement changes")
        children[parent["id"]].append(target["id"])
        if set(parent["replicaIds"]) != set(target["replicaIds"]):
            moved.append(dict(source_range=parent["id"], destination_range=target["id"],
                removed_nodes=sorted(set(parent["replicaIds"]) - set(target["replicaIds"])),
                added_nodes=sorted(set(target["replicaIds"]) - set(parent["replicaIds"]))))
    splits = [dict(source_range=rid, destination_ranges=ids) for rid, ids in children.items() if len(ids) > 1]
    source_ids = set(children)
    if any(source_ids.intersection(split["destination_ranges"]) for split in splits):
        raise ValueError("Split children require fresh IDs rather than reusing a source range ID")
    if not splits and not moved:
        raise ValueError("The requested layout does not split ranges or change replica placement")
    return dict(splits=splits, replica_changes=moved)


def destination_config(target, layout, image, metadata_image, publish=False, owner=""):
    nodes = sorted({node for r in layout for node in r["replicaIds"]})
    if nodes != list(range(1, len(nodes) + 1)) or len(nodes) > 8:
        raise ValueError("Destination needs contiguous node IDs 1..N, N<=8")
    peers = ",".join(f"{i}=kv{i}:7000" for i in nodes)
    http = ",".join(f"{i}=kv{i}:8080" for i in nodes)
    metapeers = ",".join(f"{i}={META[i-1]}:9090" for i in (1, 2, 3))
    metahttp = ",".join(f"{i}={META[i-1]}:8080" for i in (1, 2, 3))
    urls = ",".join(f"http://{name}:8080" for name in META)
    services, volumes = {}, {}
    for i in nodes:
        name = f"kv{i}"
        volumes[name + "-data"] = {}
        services[name] = dict(image=image, restart="no", networks=["migration"],
            environment=dict(KV_ID=str(i), KV_LISTEN=":7000", KV_HTTP_LISTEN=":8080", KV_PEERS=peers,
                KV_HTTP_PEERS=http, KV_DATA_DIR="/data", KV_TRANSACTIONS="true", KV_TXN_RECOVERY="true",
                KV_TXN_TOPOLOGY_FENCING="true", KV_METADATA_URLS=urls, KV_REQUEST_TIMEOUT="5s",
                KV_RANGE_LAYOUT_JSON=json.dumps(layout, separators=(",", ":"))),
            volumes=[name + "-data:/data"])
        if publish:
            services[name]["ports"] = [f"127.0.0.1:{27000+i}:7000", f"127.0.0.1:{28080+i}:8080"]
    for i, name in enumerate(META, 1):
        volumes[name + "-data"] = {}
        services[name] = dict(image=metadata_image, restart="no", networks=["migration"],
            environment=dict(METADATA_NODE_ID=str(i), METADATA_PEERS=metapeers,
                METADATA_HTTP_PEERS=metahttp, RANGE_NODES=http), volumes=[name + "-data:/data"])
    if publish:
        services["metadata"]["ports"] = ["127.0.0.1:28080:8080"]
    services["tools"] = dict(image=image, profiles=["tools"], entrypoint=[], networks=["migration"],
                             environment=dict(KV_ADDRS=",".join(f"kv{i}:7000" for i in nodes)))
    labels = {"kvmaintenance.owner": owner}
    for service in services.values():
        service["labels"] = labels
    for volume in volumes.values():
        volume["labels"] = labels
    return dict(name=target, services=services, volumes=volumes,
                networks=dict(migration=dict(driver="bridge", labels=labels)))


class Migration:
    def __init__(self, args, layout):
        self.args, self.layout = args, layout
        files = getattr(args, "source_compose", None)
        self.source = ["docker", "compose"] + [part for path in files for part in ("-f", path)] if files else SOURCE
        self.source_kv = list(KV)
        self.directory = ROOT / ".local-tests" / "migrations" / (datetime.datetime.now().strftime("%Y%m%d-%H%M%S") + "-" + uuid.uuid4().hex[:6])
        self.directory.mkdir(parents=True)
        self.compose_path = self.directory / "compose.json"
        self.dest = ["docker", "compose", "-f", str(self.compose_path)]
        self.ids, self.source_volumes = {}, {}
        self.sequence = 0
        self.destination_created = False
        self.owner = uuid.uuid4().hex
        self.source_stopped = False
        self.export_name = None
        self.report = dict(status="RUNNING", target=args.target, layout=layout,
            boundary="Latest values in a new transaction/snapshot epoch; historical IDs/timestamps stay on source",
            clients_must_be_paused=True, source_retained=True, volumes_deleted=False)
        source_root = pathlib.Path(__file__).resolve().parents[2]
        self.report["source"] = runpy.run_path(str(source_root / "eval" / "provenance.py"))["capture"]("maintenance")

    def check_destination_names(self):
        expected = {self.args.target + "_" + name for name in self.config["volumes"]}
        existing = set(self.command(["docker", "volume", "ls", "--format", "{{.Name}}"]).splitlines())
        if expected.intersection(existing):
            raise ValueError("Destination volume name already exists, including an unlabelled volume")
        networks = set(self.command(["docker", "network", "ls", "--format", "{{.Name}}"]).splitlines())
        if self.args.target + "_migration" in networks:
            raise ValueError("Destination network name already exists")

    def stop_destination(self):
        # Pin and validate IDs before stopping; never stop a source or another run.
        ids = self.command(self.dest + ["ps", "-aq"]).splitlines()
        for cid in ids:
            info = self.inspect(cid)
            if info["Config"]["Labels"].get("kvmaintenance.owner") != self.owner:
                raise RuntimeError("Refusing to stop a destination container owned by another run")
            if any(cid.startswith(source) or source.startswith(cid) for source in self.ids.values()):
                raise RuntimeError("Destination unexpectedly refers to source")
        if ids:
            self.command(["docker", "stop"] + ids, timeout=120)
            if any(self.inspect(cid)["State"]["Running"] for cid in ids):
                raise RuntimeError("Destination still serving; refusing to resume source")

    def stop_export(self):
        if not self.export_name:
            return
        ids = self.command(["docker", "ps", "-aq", "--filter", "name=^/" + self.export_name + "$",
                            "--filter", "label=kvmaintenance.owner=" + self.owner]).splitlines()
        for cid in ids:
            if self.inspect(cid)["Config"]["Labels"].get("kvmaintenance.owner") != self.owner:
                raise RuntimeError("Exporter ownership mismatch")
            self.command(["docker", "rm", "-f", cid])

    def command(self, args, timeout=90, input_bytes=None):
        self.sequence += 1
        print("RUN " + subprocess.list2cmdline(args), flush=True)
        prefix = self.directory / f"command-{self.sequence:04d}"
        with prefix.with_suffix(".stdout").open("wb") as out, prefix.with_suffix(".stderr").open("wb") as err:
            result = subprocess.run(args, cwd=ROOT, input=input_bytes, stdout=out, stderr=err, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"Command {self.sequence} failed: " + prefix.with_suffix(".stderr").read_text(errors="replace")[-2000:])
        return prefix.with_suffix(".stdout").read_text(encoding="utf-8").strip()

    def inspect(self, cid):
        return json.loads(self.command(["docker", "inspect", cid]))[0]

    def api(self, container, path, body=None, url="http://localhost:8080"):
        code = ("import json,sys,urllib.request; "
                "body=json.loads(sys.argv[2]); "
                "r=urllib.request.Request(sys.argv[3]+sys.argv[1],data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'}); "
                "print(urllib.request.urlopen(r,timeout=5).read().decode())")
        return json.loads(self.command(["docker", "exec", container, "python", "-c", code, path, json.dumps(body), url]))

    def wait(self, fn, description, timeout=100):
        deadline, last = time.monotonic() + timeout, None
        while time.monotonic() < deadline:
            try:
                if fn():
                    return
            except Exception as error:
                last = error
            time.sleep(1)
        raise TimeoutError(f"Timed out: {description}; last error={last}")

    def discover(self):
        config = json.loads(self.command(self.source + ["config", "--format", "json"]))
        source_nodes = sorted(int(name[2:]) for name in config["services"] if re.fullmatch(r"kv[1-8]", name))
        if not source_nodes or source_nodes != list(range(1, len(source_nodes) + 1)):
            raise ValueError("Source needs contiguous KV node IDs 1..N, N<=8")
        self.source_kv = [f"kv{i}" for i in source_nodes]
        if config["name"] == self.args.target:
            raise ValueError("Destination must differ from source")
        for kind in ("container", "volume", "network"):
            listing = ["docker", "ps", "-aq"] if kind == "container" else ["docker", kind, "ls", "-q"]
            if self.command(listing + ["--filter", "label=com.docker.compose.project=" + self.args.target]):
                raise ValueError("Destination resources already exist; choose a new target")
        for name in self.source_kv + META:
            ids = self.command(self.source + ["ps", "-aq", name]).splitlines()
            if len(ids) != 1:
                raise ValueError("Expected one existing source container for " + name)
            cid = ids[0]
            info = self.inspect(cid)
            mounts = info["Mounts"]
            if (not info["State"]["Running"] or info["Config"]["Labels"].get("com.docker.compose.project") != config["name"] or
                    info["HostConfig"]["RestartPolicy"]["Name"] not in ("", "no") or len(mounts) != 1 or
                    mounts[0]["Type"] != "volume" or mounts[0]["Destination"] != "/data"):
                raise ValueError("Source must have one independent volume per running static service with restart disabled")
            if name in self.source_kv and not {"KV_TRANSACTIONS=true", "KV_TXN_RECOVERY=true", "KV_TXN_TOPOLOGY_FENCING=true"}.issubset(info["Config"]["Env"]):
                raise ValueError("Source requires transactions, owned recovery and topology fencing")
            self.ids[name] = cid
            self.source_volumes[name] = mounts[0]["Name"]
        if len(set(self.source_volumes.values())) != len(self.source_kv) + len(META):
            raise ValueError("Source volumes must be independent")
        for volume in self.source_volumes.values():
            consumers = self.command(["docker", "ps", "-q", "--filter", "volume=" + volume]).splitlines()
            if any(not any(cid.startswith(source) or source.startswith(cid) for source in self.ids.values()) for cid in consumers):
                raise ValueError("A source volume has another running consumer")
        ranges = self.api(self.ids["metadata"], "/api/metadata/ranges")["ranges"]
        self.source_layout = validate_layout([{k: (r[k] or "") if k in ("startKey", "endKey") else r[k]
            for k in ("id", "startKey", "endKey", "replicaIds")} for r in ranges])
        if {node for r in self.source_layout for node in r["replicaIds"]} != set(source_nodes):
            raise ValueError("Source layout nodes must match the configured KV services")
        self.report.update(source_project=config["name"], source_container_ids=self.ids, source_layout=self.source_layout)
        self.report["changes"] = describe_changes(self.source_layout, self.layout)

    def assert_stopped(self):
        for cid in self.ids.values():
            if self.inspect(cid)["State"]["Running"]:
                raise RuntimeError("A source container restarted during maintenance")
        for volume in self.source_volumes.values():
            if self.command(["docker", "ps", "-q", "--filter", "volume=" + volume]):
                raise RuntimeError("A source volume has a running consumer")

    def destination_ids(self):
        return {name: self.command(self.dest + ["ps", "-q", name]) for name in self.config["services"] if name != "tools"}

    def tool(self, action, data=None):
        peers = ",".join(f"kv{i}:7000" for i in self.nodes)
        timeout = "10m" if action == "import" else "45s"
        return json.loads(self.command(self.dest + ["run", "--rm", "--no-deps", "-T", "tools", "kvmigrate", action,
            "--addrs", peers, "--layout-json", json.dumps(self.layout), "--timeout", timeout], input_bytes=data,
            timeout=700 if action == "import" else 90))

    def verify_eventually(self, raw, description):
        observed = {}
        def verify():
            observed.update(self.tool("verify", raw))
            return observed.get("status") == "PASS"
        self.wait(verify, description, timeout=100)
        return observed

    def audit_destination(self, expected):
        metadata = self.destination_ids()["metadata"]
        records = self.api(metadata, "/api/metadata/ranges")["ranges"]
        routes = {r["id"]: r for r in records}
        for r in self.layout:
            route = routes.get(r["id"], {})
            if (route.get("leaderId") not in r["replicaIds"] or sorted(route.get("replicaIds", [])) != sorted(r["replicaIds"]) or
                    (route.get("startKey") or "") != r["startKey"] or (route.get("endKey") or "") != r["endKey"]):
                return False
        # Probe every node/range pair. Nonmembers must not host the range.
        code = """import json,sys,urllib.request,urllib.error
out=[]
for node in json.loads(sys.argv[1]):
 for r in json.loads(sys.argv[2]):
  url='http://kv%d:8080/_range/stats?rangeId=%d'%(node,r['id'])
  try:
   with urllib.request.urlopen(url,timeout=3) as response: out.append(dict(node=node,range=r['id'],status=200,stats=json.load(response)))
  except urllib.error.HTTPError as e: out.append(dict(node=node,range=r['id'],status=e.code))
print(json.dumps(out))
"""
        observations = json.loads(self.command(["docker", "exec", metadata, "python", "-c", code, json.dumps(self.nodes), json.dumps(self.layout)]))
        for item in observations:
            r = next(r for r in self.layout if r["id"] == item["range"])
            member = item["node"] in r["replicaIds"]
            if not member:
                if item["status"] != 404:
                    raise AssertionError("Nonmember physically hosts a range")
            elif item["status"] != 200 or item["stats"]["keyCount"] != expected["ranges"][str(r["id"])]["keys"]:
                return False
        self.report["placement_observations"] = observations
        return True

    def run(self):
        try:
            self.discover()
            self.command(["docker", "build", "-t", "kvstore:maintenance", "."], timeout=600)
            self.command(["docker", "build", "-t", "kvstore-metadata:maintenance", "-f", "2-SharingAndMetadata/Dockerfile", "."], timeout=600)
            image = self.command(["docker", "image", "inspect", "--format", "{{.Id}}", "kvstore:maintenance"])
            metadata_image = self.command(["docker", "image", "inspect", "--format", "{{.Id}}", "kvstore-metadata:maintenance"])
            self.config = destination_config(self.args.target, self.layout, image, metadata_image, self.args.publish, self.owner)
            self.check_destination_names()
            self.nodes = sorted({node for r in self.layout for node in r["replicaIds"]})
            self.compose_path.write_text(json.dumps(self.config, indent=2), encoding="utf-8")
            self.report["images"] = dict(kv=image, metadata=metadata_image)
            self.report["owner"] = self.owner
            self.wait(lambda: not self.api(self.ids["metadata"], "/internal/transactions")["transactions"], "source transaction drain")
            self.report["maintenance_started_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            started = time.monotonic()
            # Set before stopping so a partial Docker-stop failure still recovers.
            self.source_stopped = True
            self.command(["docker", "stop"] + [self.ids[name] for name in self.source_kv])
            if self.api(self.ids["metadata"], "/internal/transactions")["transactions"]:
                raise RuntimeError("Transactions appeared during shutdown; resume, pause clients and retry")
            self.command(["docker", "stop"] + [self.ids[name] for name in META])
            self.assert_stopped()
            export_started = time.monotonic()
            self.export_name = "kvmaintenance-export-" + self.owner
            export = ["docker", "run", "--rm", "--name", self.export_name, "--label", "kvmaintenance.owner=" + self.owner,
                      "--network", "none", "--entrypoint", "kvmigrate"]
            for i, name in enumerate(self.source_kv, 1):
                export += ["--mount", f"type=volume,src={self.source_volumes[name]},dst=/source/{i},readonly"]
            export += [image, "export", "--layout-json", json.dumps(self.source_layout), "--roots",
                       ",".join(f"{i}=/source/{i}" for i in range(1, len(self.source_kv) + 1))]
            raw = self.command(export, timeout=300).encode()
            self.report["export_seconds"] = time.monotonic() - export_started
            snapshot = json.loads(raw)
            (self.directory / "snapshot.json").write_bytes(raw)
            expected = placement(self.layout, snapshot["entries"])
            changes = self.report.get("changes") or describe_changes(self.source_layout, self.layout)
            exercised = {rid for split in changes["splits"] for rid in split["destination_ranges"]}
            exercised.update(move["destination_range"] for move in changes["replica_changes"])
            if any(expected["ranges"][str(rid)]["keys"] == 0 for rid in exercised):
                raise ValueError("Split/moved ranges need live data for this demonstration gate; seed both sides of the split")
            self.report.update(snapshot_sha256=snapshot["sha256"], keys=len(snapshot["entries"]),
                placement_before=placement(self.source_layout, snapshot["entries"]), placement_after=expected)
            self.destination_created = True
            self.command(self.dest + ["up", "-d"], timeout=120)
            metadata = self.destination_ids()["metadata"]
            def register():
                current = self.api(metadata, "/api/metadata/ranges")
                descriptors = [dict(r, leaderId=0) for r in self.layout]
                self.api(metadata, "/api/metadata/commands", dict(type="replace_ranges", expectedVersion=current["version"],
                    removeRangeIds=[r["id"] for r in current["ranges"]], ranges=descriptors))
                return True
            self.wait(register, "fresh destination registration")
            empty = placement(self.layout, [])
            self.wait(lambda: self.audit_destination(empty), "empty destination groups elected")
            import_started = time.monotonic()
            self.report["import"] = self.tool("import", raw)
            self.report["import_and_readback_seconds"] = time.monotonic() - import_started
            self.report["snapshot_bytes"] = len(raw)
            self.wait(lambda: self.audit_destination(expected), "all destination replicas applied imported data")
            self.report["cross_range_probe"] = self.tool("probe")
            # A real destination replica crash and a complete destination KV restart.
            destination = self.destination_ids()
            target = "kv" + str(self.nodes[-1])
            self.command(["docker", "kill", "--signal", "KILL", destination[target]])
            try:
                self.report["verify_with_replica_down"] = self.verify_eventually(raw, "reads/transactions through surviving quorum")
            finally:
                self.command(["docker", "start", destination[target]])
            self.command(self.dest + ["restart"] + [f"kv{i}" for i in self.nodes])
            self.report["verify_after_restart"] = self.verify_eventually(raw, "value readback after destination restart")
            self.wait(lambda: self.audit_destination(expected), "replicas recovered after restart")
            if getattr(self.args, "verify_bank", False):
                self.command(self.dest + ["run", "--rm", "--no-deps", "-T", "--volume",
                    self.directory.as_posix() + ":/migration-results", "tools", "kvbench", "--workload", "bank",
                    "--duration", "40s", "--concurrency", "4", "--accounts", "10", "--op-timeout", "10s",
                    "--out", "/migration-results/bank.json"], timeout=160)
                bank = json.loads((self.directory / "bank.json").read_text(encoding="utf-8"))
                runpy.run_path(str(ROOT / "eval" / "check_result.py"))["check"](bank)
                self.report["bank_after_migration"] = bank
            self.assert_stopped()
            self.report.update(status="PASS", maintenance_seconds=time.monotonic() - started,
                destination_container_ids=self.destination_ids(), source_state="stopped; retained for rollback",
                cutover="Operator must reconnect clients; do not replay source transaction IDs or snapshots on destination")
            print("PASS: destination verified. Source remains stopped; reconnect clients explicitly.", flush=True)
            return 0
        except BaseException as error:
            self.report.update(status="FAIL", error=str(error))
            # Never resume the source while the new epoch is still serving.
            try:
                if self.destination_created:
                    self.stop_destination()
                self.stop_export()
                if self.source_stopped:
                    self.command(["docker", "start"] + list(self.ids.values()), timeout=120)
                    self.report["source_recovery"] = "restart requested"
            except Exception as cleanup_error:
                self.report["cleanup_error"] = str(cleanup_error)
            print("FAIL: " + str(error), file=sys.stderr)
            return 1
        finally:
            (self.directory / "report.json").write_text(json.dumps(self.report, indent=2), encoding="utf-8")
            print("Evidence: " + str(self.directory), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layout", default=str(ROOT / "deploy" / "maintenance-layout.json"))
    parser.add_argument("--target", required=True, help="fresh Compose project name")
    parser.add_argument("--source-compose", action="append", help="source Compose file; repeat for overlays (default: transaction deployment)")
    parser.add_argument("--run", action="store_true", help="perform migration; default is an offline plan")
    parser.add_argument("--publish", action="store_true", help="publish destination ports on loopback for manual cutover/demo")
    parser.add_argument("--verify-bank", action="store_true", help="run a 40s bank gate after migration checks; resets the destination benchmark accounts")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9-]{2,39}", args.target):
        parser.error("target must be 3..40 lowercase letters/digits/hyphens, starting with a letter")
    layout = validate_layout(json.loads(pathlib.Path(args.layout).read_text(encoding="utf-8")))
    if not args.run:
        print(json.dumps(dict(target=args.target, layout=layout, pause_clients=True,
            source_on_success="stopped and retained", mode="latest-values-new-epoch", deletes_volumes=False,
            verifies=["all imported values", "physical placement", "cross-range transfer", "replica crash", "KV restart"]), indent=2))
        return 0
    lock = ROOT / ".local-tests" / "maintenance.lock"
    lock.parent.mkdir(exist_ok=True)
    try:
        with lock.open("x", encoding="utf-8") as stream:
            stream.write(args.target)
    except FileExistsError:
        parser.error("maintenance.lock exists; inspect the prior run before removing it")
    try:
        if (ROOT / ".local-tests" / "active.lock").exists():
            parser.error("A validation/evaluation run is active; do not migrate concurrently")
        return Migration(args, layout).run()
    finally:
        lock.unlink(missing_ok=True)


if __name__ == "__main__":
    sys.exit(main())
