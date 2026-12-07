"""Read-only source-cluster diagnostics; does not restart services or write data."""
import argparse
import concurrent.futures
import json
import pathlib
import subprocess

ROOT = pathlib.Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "-f", "docker-compose.yml", "-f", "deploy/docker-compose.transactions.yml"]
SERVICES = ["kv1", "kv2", "kv3", "metadata", "metadata2", "metadata3"]
PROBE = r'''
import json,os,pathlib,sqlite3,time,urllib.request
out={}
status=pathlib.Path('/proc/1/status').read_text()
out['process']=[line for line in status.splitlines() if line.startswith(('Threads:','VmRSS:','VmSize:'))]
out['open_fds']=len(list(pathlib.Path('/proc/1/fd').iterdir()))
db=sqlite3.connect('file:/data/metadata.sqlite3?mode=ro',uri=True,timeout=2)
db.execute('PRAGMA query_only=ON')
queries={'raft':'SELECT current_term,voted_for,commit_index FROM raft_meta',
 'applied':'SELECT last_applied,version FROM metadata_state',
 'last_log':'SELECT MAX(log_index) FROM raft_log',
 'transactions':"SELECT json_extract(record,'$.status'),COUNT(*) FROM transactions GROUP BY 1",
 'lease_tick':'SELECT * FROM transaction_lease_clock'}
for key,query in queries.items():
 try:out[key]=db.execute(query).fetchall()
 except Exception as e:out[key]={'error':str(e)}
db.close()
out['http']={}
for path in ('/healthz','/api/metadata/ranges'):
 started=time.monotonic()
 try:
  with urllib.request.urlopen('http://localhost:8080'+path,timeout=3) as r: result={'status':r.status,'body':r.read(4096).decode()}
 except Exception as e:result={'error':str(e)}
 result['seconds']=round(time.monotonic()-started,3);out['http'][path]=result
print(json.dumps(out))
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=pathlib.Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    def capture(name, command, timeout=30):
        try:
            result = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                    timeout=timeout, encoding="utf-8", errors="replace")
            (args.out / (name + ".txt")).write_text(result.stdout + result.stderr, encoding="utf-8")
            return result.stdout if result.returncode == 0 else ""
        except Exception as error:
            (args.out / (name + ".txt")).write_text(str(error), encoding="utf-8")
            return ""

    raw = capture("containers", COMPOSE + ["ps", "-aq"])
    ids = raw.splitlines()
    if not ids:
        raise SystemExit("Cannot discover source containers; see containers.txt")
    capture("resources", ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids])
    inspect = capture("state-inspection", ["docker", "inspect", "--format",
        '{{json .State}} {{.Name}} restarts={{.RestartCount}}', *ids])
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        work = []
        for service in SERVICES:
            work.append(pool.submit(capture, service + "-logs", COMPOSE + ["logs", "--no-color", "--tail", "2500", service]))
            if service.startswith("metadata"):
                work.append(pool.submit(capture, service + "-probe", COMPOSE + ["exec", "-T", service, "python", "-c", PROBE]))
        for future in work:
            future.result()
    print("Saved read-only diagnostics to " + str(args.out.resolve()))


if __name__ == "__main__":
    main()
