"""Record source identity and experiment settings, without storing credentials."""
import datetime
import hashlib
import json
import os
import pathlib
import platform
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, timeout=10).decode("utf-8").strip()


def capture(deployment):
    result = dict(recorded_at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                  deployment=deployment, platform=platform.platform(),
                  settings={key: os.environ.get(key) for key in
                            ("NODES", "KV_SPLITS", "DURATION", "QUICK", "SCENARIOS", "FAILOVER_TRIALS", "KV_ATTEMPT_TIMEOUT")},
                  limitations=["Persistent data/history retained between scenarios",
                               "Source hashes identify the checkout; capture Docker image IDs separately",
                               "Bank completions include aborts/no-ops"])
    try:
        result.update(commit=git("rev-parse", "HEAD"), branch=git("branch", "--show-current"),
                      working_tree=git("status", "--porcelain"))
        hashes = {}
        paths = git("ls-files", "-z", "--cached", "--others", "--exclude-standard").split("\0")
        extensions = {".go", ".py", ".js", ".cjs", ".css", ".html", ".yml", ".yaml", ".sh", ".mod", ".sum", ".proto"}
        for name in sorted(set(paths)):
            path = ROOT / name
            deployment_json = name.startswith("deploy/") and path.suffix == ".json"
            if path.is_file() and (path.suffix in extensions or deployment_json or path.name.startswith("Dockerfile") or path.name == ".dockerignore"):
                hashes[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        result["source_sha256"] = hashes
    except (OSError, subprocess.SubprocessError) as error:
        result["source_identity_error"] = str(error)
    return result


if __name__ == "__main__":
    pathlib.Path(sys.argv[1]).write_text(json.dumps(capture(sys.argv[2]), indent=2), encoding="utf-8")
