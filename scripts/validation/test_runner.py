"""Runner regression checks; no Docker access or external services needed."""
import json
import pathlib
import runpy
import types
import unittest
import tempfile
import urllib.error
import io
from unittest.mock import patch

module = runpy.run_path(str(pathlib.Path(__file__).with_name("run_docker_tests.py")))
Suite, check_bank = module["Suite"], module["check_bank"]


class RunnerTests(unittest.TestCase):
    def test_checkout_contains_every_validation_source(self):
        root = module["ROOT"]
        self.assertTrue((root / "go.mod").is_file())
        for name in ("coordinator_crash_probe.go", "recovery_probe.go"):
            self.assertTrue((root / "scripts" / "validation" / "testdata" / name).is_file())
        with patch("runpy.run_path", return_value={"run": lambda suite: "called"}) as load:
            self.assertEqual(Suite.coordinator_crash_windows(object()), "called")
            self.assertEqual(pathlib.Path(load.call_args.args[0]),
                             pathlib.Path(__file__).with_name("crash_windows.py").resolve())

    def test_crash_bindings_normalize_only_unbounded_edges(self):
        crash = runpy.run_path(str(pathlib.Path(__file__).with_name("crash_windows.py")))
        normalize = crash["normalized_bindings"]
        go = [dict(id=1, startKey="", endKey="m", replicaIds=[1, 2, 3]),
              dict(id=2, startKey="m", endKey="", replicaIds=[1, 2, 3])]
        metadata = json.loads(json.dumps(go))
        metadata[0]["startKey"] = None
        metadata[1]["endKey"] = None
        self.assertEqual(normalize(go), normalize(metadata))
        for key, value in (("id", 3), ("startKey", "a"), ("endKey", "n"), ("replicaIds", [1, 2])):
            changed = json.loads(json.dumps(metadata))
            changed[0][key] = value
            self.assertNotEqual(normalize(go), normalize(changed))
        for value in (0, False, []):
            with self.assertRaises(AssertionError):
                normalize([dict(id=1, startKey=value, endKey="m", replicaIds=[1])])

    def test_public_crash_runner_requires_four_real_kills_and_stops_clone(self):
        self.crash_scenario()

    def test_public_crash_runner_stops_clone_when_physical_window_is_wrong(self):
        self.crash_scenario(fail_inspection=True)

    def crash_scenario(self, fail_inspection=False):
        crash=runpy.run_path(str(pathlib.Path(__file__).with_name("crash_windows.py")))
        services=module["KV"]+module["META"]
        restored=dict(owner="nonce", network="private",containers={s:"clone-"+s for s in services},volumes={s:"volume-"+s for s in services})
        manifest=dict(services=[dict(name=s,sourceVolume="source-"+s, environment=["KV_TXN_RECOVERY=true","KV_TXN_TOPOLOGY_FENCING=true"]) for s in services])
        calls=[]; killed=[]; stopped=[]; current={}; running=[False]
        def record(terminal=False):
            pending=current["point"] in ("after-first-prepare","after-prepared")
            return dict(txnId=current["txnId"],requestHash="hash",startTimestamp=10,ownerToken="owner",participants=[1,2],
                participantRanges=[dict(id=1),dict(id=2)],acknowledged=[1,2] if terminal else [],
                status=("ABORTED" if pending else "COMMITTED") if terminal else ("PENDING" if pending else "COMMITTED"),
                commitTimestamp=0 if pending else 20)
        def command(argv, **kwargs):
            calls.append(argv)
            if argv[:2]==["go","build"]:
                pathlib.Path(argv[argv.index("-o")+1]).write_bytes(b"binary")
                return ""
            if len(argv)>1 and argv[1]=="create": return json.dumps(manifest)
            if len(argv)>1 and argv[1]=="restore": return json.dumps(restored)
            if argv[:3]==["docker","image","inspect"]: return json.dumps([dict(Os="linux",Architecture="amd64")])
            if argv[:2]==["docker","inspect"]:
                if argv[-1]=="source-kv1": return json.dumps([dict(Image="image")])
                service=argv[-1].removeprefix("clone-")
                return json.dumps([dict(Id=argv[-1],Config=dict(Labels={"kvbackup.restore":"nonce"}),
                    State=dict(Running=False,ExitCode=137),HostConfig=dict(PortBindings={},RestartPolicy=dict(Name="no")),
                    NetworkSettings=dict(Networks={"private":{}}),Mounts=[dict(Name="volume-"+service,Destination="/data")])])
            if argv[:2]==["docker","cp"] and argv[-1].endswith("kv-txn-crash.new"):
                current.update(json.loads(pathlib.Path(argv[2]).read_text()))
            if argv[:2]==["docker","kill"]:
                self.assertEqual(argv[-1],"clone-kv1"); killed.append(argv[-1]);running[0]=False
            if argv[:4]==["docker","exec","clone-kv1","cat"]:
                return json.dumps(dict(point=current["point"],record=record()))
            if "--mode" in argv:
                mode=argv[argv.index("--mode")+1]
                if mode=="inspect":
                    if fail_inspection: raise AssertionError("wrong physical window")
                    return json.dumps(dict(record=record(),participants=[1,2]))
                return json.dumps(dict(success=True))
            return ""
        def wait(predicate, description, **kwargs): self.assertTrue(predicate(), description)
        def popen(argv, **kwargs):
            running[0]=True
            kwargs["stdout"].write(b'{"rpc_error":"rpc error: code = Unavailable desc = EOF"}')
            kwargs["stdout"].flush()
            def terminate(): running[0]=False
            return types.SimpleNamespace(poll=lambda:None if running[0] else 0,wait=lambda **kw:0,terminate=terminate)
        with tempfile.TemporaryDirectory() as directory:
            fake=types.SimpleNamespace(run_dir=pathlib.Path(directory),sequence=0,containers={s:"source-"+s for s in services},
                command=command,event=lambda message:None,balances=lambda:{"b-acct-000":100},ready=lambda:True,wait=wait,
                clone_api=lambda restored,path,**kwargs:record(True) if "transactions/status" in path else "100",
                stop_restore=lambda clone:stopped.append(clone))
            with patch.object(crash["subprocess"],"Popen",side_effect=popen):
                if fail_inspection:
                    with self.assertRaisesRegex(AssertionError,"wrong physical window"): crash["run"](fake)
                else:
                    result=crash["run"](fake)
                    self.assertEqual([w["point"] for w in result["windows"]],list(crash["POINTS"]))
                    self.assertTrue(result["source_balances_unchanged"])
            self.assertEqual(stopped,[restored])
            self.assertEqual(len(killed),0 if fail_inspection else 4)
            self.assertTrue(all(call[-1]=="clone-kv1" for call in calls if call[:2]==["docker","kill"]))
            for call in calls:
                if call[:3]==["docker","cp","-"]:
                    self.assertIn(call[-1],["clone-kv1:/","clone-kv2:/","clone-kv3:/"])

    def test_crash_instrumentation_requires_stopped_owned_isolated_clones(self):
        crash = runpy.run_path(str(pathlib.Path(__file__).with_name("crash_windows.py")))
        services = module["KV"] + module["META"]
        restored = dict(owner="nonce", network="private", containers={s:"clone-"+s for s in services},
                        volumes={s:"volume-"+s for s in services})
        manifest = dict(services=[dict(sourceVolume="source-"+s) for s in services])
        for failure in (None, "owner", "running", "ports", "network", "volume", "restart", "source-id"):
            calls = []
            def command(argv, **kwargs):
                calls.append(argv)
                service = argv[-1].removeprefix("clone-")
                info = dict(Id=argv[-1], Config=dict(Labels={"kvbackup.restore":"nonce"}),
                    State=dict(Running=False), HostConfig=dict(PortBindings={}, RestartPolicy=dict(Name="no")),
                    NetworkSettings=dict(Networks={"private":{}}),
                    Mounts=[dict(Name="volume-"+service, Destination="/data")])
                if failure=="owner": info["Config"]["Labels"]["kvbackup.restore"]="wrong"
                if failure=="running": info["State"]["Running"]=True
                if failure=="ports": info["HostConfig"]["PortBindings"]={"7000/tcp":[{}]}
                if failure=="network": info["NetworkSettings"]["Networks"]={"source-net":{}}
                if failure=="volume": info["Mounts"][0]["Name"]="source-kv1"
                if failure=="restart": info["HostConfig"]["RestartPolicy"]["Name"]="always"
                if failure=="source-id": info["Id"]="original"
                return json.dumps([info])
            fake=types.SimpleNamespace(command=command, containers={"kv1":"original"})
            if failure:
                with self.assertRaises(AssertionError): crash["check_isolation"](fake, restored, manifest)
            else:
                crash["check_isolation"](fake, restored, manifest)
            self.assertTrue(all(call[:2]==["docker","inspect"] for call in calls))

    def test_restore_cleanup_requires_owner_and_excludes_source_ids(self):
        for owner, cid in [('wrong', 'clone-id'), ('nonce', 'source-id')]:
            calls=[]
            def command(argv, **kwargs):
                calls.append(argv)
                return json.dumps([{'Id':cid,'Config':{'Labels':{'kvbackup.restore':owner}}}])
            fake=types.SimpleNamespace(command=command,containers={'kv1':'source-id'})
            with self.assertRaisesRegex(RuntimeError, 'Refusing to stop'):
                Suite.stop_restore(fake,dict(owner='nonce',containers={'kv1':cid}))
            self.assertTrue(all(call[1]=='inspect' for call in calls))
        calls=[]
        def command(argv, **kwargs):
            calls.append(argv)
            return json.dumps([{'Id':'clone-id','Config':{'Labels':{'kvbackup.restore':'nonce'}}}])
        fake=types.SimpleNamespace(command=command,containers={'kv1':'source-id'})
        Suite.stop_restore(fake,dict(owner='nonce',containers={'kv1':'clone-id'}))
        self.assertEqual(calls[-1],['docker','stop','--time','15','clone-id'])

    def test_clone_http_probe_never_uses_published_host_ports(self):
        calls=[]
        def command(argv, **kwargs):
            calls.append(argv)
            compile(argv[-1],'<clone-http-probe>','exec')
            return '"value"'
        fake=types.SimpleNamespace(command=command)
        for body in (None, {}):
            self.assertEqual(Suite.clone_api(fake,{'containers':{'metadata':'clone-meta'}},'/api/kv?key=probe',body,raw=True),'value')
        for argv in calls:
            self.assertEqual(argv[:5],['docker','exec','clone-meta','python','-c'])
            self.assertIn('http://localhost:8080',argv[-1])
            self.assertNotIn('18080',argv[-1])

    def test_backup_restore_checks_snapshot_independence_and_stops_only_clones(self):
        self.backup_scenario()

    def test_backup_restore_failure_still_stops_reported_partial_clones(self):
        self.backup_scenario(fail_restore=True)

    def backup_scenario(self, fail_restore=False):
        state={'source':'', 'clone':'before-backup'}
        calls=[]
        restored=dict(target='restore',network='isolated-net',owner='nonce',started=True,
            containers={s:'clone-'+s for s in module['KV']+module['META']},
            volumes={s:'clone-'+s+'-data' for s in module['KV']+module['META']})
        journal=dict(txnId='completed',status='COMMITTED',participants=[1,2],acknowledged=[1,2],commitTimestamp=5)
        with tempfile.TemporaryDirectory() as directory:
            fake=types.SimpleNamespace(run_dir=pathlib.Path(directory), sequence=0,
                args=types.SimpleNamespace(metadata_url='http://localhost:18080'),
                containers={s:'source-'+s for s in module['KV']+module['META']},
                balances=lambda:{'b-acct-000':105,'x-acct-001':895},
                api=lambda p,body=None: {'timestamp':10} if body is not None else journal,
                ready=lambda:True, event=lambda message:None)
            def command(argv, **kwargs):
                fake.sequence+=1
                calls.append(argv)
                if 'put' in argv:
                    if argv[:2]==['docker','exec']:
                        state['clone']=argv[-1]
                    else:
                        state['source']=argv[-1]
                    return 'OK'
                if 'create' in argv:
                    self.assertEqual(state['source'],'before-backup')
                    return json.dumps({'services':[{'sourceVolume':'source-data'}]})
                if 'restore' in argv:
                    self.assertEqual(state['source'],'after-backup')
                    (fake.run_dir/f'command-{fake.sequence:04d}.stdout').write_text(json.dumps(restored))
                    if fail_restore:raise RuntimeError('restore command failed')
                    return json.dumps(restored)
                if argv[:2]==['docker','inspect']:
                    return json.dumps([{'Id':argv[-1],'Config':{'Labels':{'kvbackup.restore':'nonce'}},
                        'HostConfig':{'PortBindings':{}},'NetworkSettings':{'Networks':{'isolated-net':{}}},'Mounts':[]}])
                return 'completed'
            def clone_api(result,path,body=None,raw=False):
                if path=='/api/metadata/ranges':return {'ranges':[{'id':1,'leaderId':2},{'id':2,'leaderId':3}]}
                if path.startswith('/internal/transactions/status'):return journal
                if body is not None:return {'timestamp':11}
                if 'acct-' in path:return str(105 if 'b-acct' in path else 895)
                return state['clone']
            fake.command=command
            fake.clone_api=clone_api
            fake.stop_restore=types.MethodType(Suite.stop_restore,fake)
            fake.wait=lambda predicate,*args,**kwargs:self.assertTrue(predicate())
            with patch.object(module['urllib'].request,'urlopen',side_effect=lambda *a,**k:io.BytesIO(state['source'].encode())):
                if fail_restore:
                    with self.assertRaisesRegex(RuntimeError,'restore command failed'):Suite.backup_restore(fake)
                else:
                    evidence=Suite.backup_restore(fake)
                    self.assertTrue(evidence['clone_containers_stopped'])
                    self.assertEqual(evidence['sentinel_clone_at_restoration'],'before-backup')
                    self.assertEqual(state,{'source':'after-backup','clone':'clone-only'})
            stops=[call for call in calls if call[:2]==['docker','stop']]
            self.assertEqual(len(stops),1)
            self.assertEqual(set(stops[0][4:]),set(restored['containers'].values()))
            self.assertTrue((fake.run_dir/'backup-restore-resources.json').exists())

    def test_topology_audit_is_read_only_and_compares_physical_descriptors(self):
        ranges=[dict(id=1,startKey=None,endKey='m',replicaIds=[1,2,3]),dict(id=2,startKey='m',endKey=None,replicaIds=[1,2,3])]
        pins=dict(pinnedRangeIds=[1,2],policy='retained-history',onlineChangesSupported=False)
        def api(path):
            return pins if path.endswith('/topology') else {'range':ranges[0 if 'b-acct' in path else 1]}
        # No command method: any attempted mutation fails this regression.
        fake=types.SimpleNamespace(api=api,balances=lambda:{'bank':1000})
        replies=[io.BytesIO(json.dumps(dict(rangeId=r['id'],startKey=r['startKey'],endKey=r['endKey'],replicas=[{'nodeId':i} for i in [1,2,3]])).encode()) for r in ranges]
        with patch.object(module['urllib'].request,'urlopen',side_effect=replies):
            result=Suite.topology_fencing(fake)
        self.assertEqual(result['pins'],pins)
        self.assertEqual(len(result['descriptors']),2)
        bad=io.BytesIO(json.dumps(dict(rangeId=1,startKey=None,endKey='g',replicas=[{'nodeId':1}])).encode())
        with patch.object(module['urllib'].request,'urlopen',return_value=bad):
            with self.assertRaises(AssertionError):Suite.topology_fencing(fake)

    def test_abandoned_owner_probe_exits_before_recovery_and_verification(self):
        seed = [{"record":{"txnId":"orphan-"+str(n), "status":"PENDING", "participants":[1,2], "acknowledged":[], "commitTimestamp":0}, "prepared_ranges":n} for n in range(3)]
        recovered = [dict(item['record'], status='ABORTED', acknowledged=[1,2]) for item in seed]
        commands, events = [], []
        with tempfile.TemporaryDirectory() as directory:
            def command(argv, **kwargs):
                commands.append(argv)
                if argv[0] == 'go':
                    events.append('build')
                    return ''
                mode = argv[argv.index('--mode')+1]
                events.append(mode)
                return json.dumps(seed if mode=='seed' else recovered)
            def api(path):
                events.append('status')
                return recovered[int(path[-1])]
            def wait(predicate, description, timeout):
                self.assertTrue(predicate(), description)
            fake = types.SimpleNamespace(run_dir=pathlib.Path(directory), args=types.SimpleNamespace(metadata_url='http://localhost:18080'),
                command=command, api=api, wait=wait, balances=lambda: {'unchanged-bank':1000})
            result = Suite.pending_owner_recovery(fake)
            self.assertEqual(events, ['build','seed','status','status','status','verify'])
            self.assertTrue(result['bank_balances_preserved'])
            self.assertEqual(result['recovered'], recovered)
            self.assertTrue((pathlib.Path(directory)/'pending-owner-seeded.json').exists())
            self.assertTrue((pathlib.Path(directory)/'pending-owner-recovered.json').exists())
            self.assertIn('recovery_probe.go', commands[0][-1])

    def test_barrier_retries_transient_errors_across_survivors(self):
        open_url = module['urllib'].request
        replies = [urllib.error.HTTPError('http://one', 504, 'timeout', {}, None),
                   urllib.error.HTTPError('http://two', 503, 'election', {}, None),
                   io.BytesIO(b'{"timestamp":123}')]
        with patch.object(open_url, 'urlopen', side_effect=replies) as mocked, patch.object(module['time'], 'sleep'):
            self.assertEqual(module['timestamp_barrier'](['http://one', 'http://two']), 123)
        self.assertEqual([call.args[0].full_url for call in mocked.call_args_list],
                         ['http://one/internal/timestamps/next', 'http://two/internal/timestamps/next', 'http://one/internal/timestamps/next'])

    def test_barrier_does_not_retry_application_errors_or_bad_timestamps(self):
        for error in (urllib.error.HTTPError('http://one', 400, 'bad request', {}, None), ValueError('bad JSON')):
            with patch.object(module['urllib'].request, 'urlopen', side_effect=error) as mocked:
                with self.assertRaises(type(error)):
                    module['timestamp_barrier'](['http://one', 'http://two'])
                self.assertEqual(mocked.call_count, 1)
        with patch.object(module['urllib'].request, 'urlopen', return_value=io.BytesIO(b'{"timestamp":true}')):
            with self.assertRaises(ValueError):
                module['timestamp_barrier'](['http://one'])

    def test_barrier_deadline_is_bounded(self):
        with patch.object(module['time'], 'monotonic', side_effect=[0, 0, 19, 19, 19]):
            with patch.object(module['urllib'].request, 'urlopen') as mocked:
                with self.assertRaises(TimeoutError):
                    module['timestamp_barrier'](['http://one'])
                mocked.assert_not_called()

    def test_front_fault_is_healed_when_progress_check_fails(self):
        commands, restored = [], []
        with tempfile.TemporaryDirectory() as directory:
            def command(argv, **kwargs):
                commands.append(argv)
                return "owned-benchmark"
            def no_progress(barrier):
                self.assertEqual(barrier, 500)
                raise AssertionError("no new commits")
            fake = types.SimpleNamespace(run_dir=pathlib.Path(directory), args=types.SimpleNamespace(duration=40),
                command=command, event=lambda message: None,
                fault=lambda name, target: (["docker", "kill", "--signal", "KILL", target], lambda: restored.append(target)),
                benchmark_state=lambda name: {"Running": True},
                inspect=lambda target: {"State": {"Running": False}},
                wait_benchmark=lambda name, timeout: {"Running": False, "ExitCode": 0},
                front_outage_barrier=lambda: 500, front_outage_progress=no_progress)
            with patch.object(module['time'], 'monotonic', side_effect=[0, 15]), patch.object(module['time'], 'sleep'):
                with self.assertRaisesRegex(AssertionError, "no new commits"):
                    Suite.bank(fake, "metadata-front-crash")
            self.assertEqual(restored, ['metadata'])
            self.assertIn(['docker', 'kill', '--signal', 'KILL', 'metadata'], commands)
            self.assertEqual(commands[-2][:2], ['docker', 'logs'])
            self.assertEqual(commands[-1][:3], ['docker', 'rm', '-f'])

    def test_front_failover_requires_running_container_configuration(self):
        Suite.check_replica_environment({"Config": {"Env": ["KV_METADATA_URLS=http://metadata:8080,http://metadata2:8080,http://metadata3:8080"]}})
        with self.assertRaises(RuntimeError):
            Suite.check_replica_environment({"Config": {"Env": ["KV_METADATA_URL=http://metadata:8080"]}})

    def test_front_progress_uses_post_fault_timestamp_and_read_only_store(self):
        commands = []
        def command(argv, **kwargs):
            commands.append(argv)
            return '123' if len(commands) == 1 else '{"new_fully_acknowledged_commits":2,"sample_transaction_ids":["txn"]}'
        fake = types.SimpleNamespace(command=command, containers={"metadata2": "owned-survivor"})
        barrier = Suite.front_outage_barrier(fake)
        evidence = Suite.front_outage_progress(fake, barrier)
        self.assertEqual(barrier, 123)
        self.assertEqual(evidence['new_fully_acknowledged_commits'], 2)
        self.assertEqual(commands[0][:3], ['docker', 'exec', 'owned-survivor'])
        compile(commands[0][-1], '<remote-timestamp-probe>', 'exec')
        self.assertIn('mode=ro', commands[1][-1])
        self.assertIn('barrier=123', commands[1][-1])
        self.assertIn("r['startTimestamp']>barrier", commands[1][-1])

    def test_benchmark_runs_detached_and_collects_logs_before_removal(self):
        commands = []
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory)
            data = dict(correctness="OK", ok=20, errors=0, details="5 audits, 0 violations, 4 aborted transfers")
            def command(argv, **kwargs):
                commands.append(argv)
                if argv[:len(module['COMPOSE'])] == module['COMPOSE']:
                    (path / "baseline.json").write_text(json.dumps(data))
                    return "owned-benchmark-id"
                return "benchmark stdout"
            fake = types.SimpleNamespace(run_dir=path, args=types.SimpleNamespace(duration=40),
                command=command, event=lambda message: None,
                wait_benchmark=lambda name, timeout: {"Running": False, "ExitCode": 0},
                wait=lambda *args: None, ready=lambda: True,
                balances=lambda: {str(i): (90 if i==0 else 110 if i==1 else 100) for i in range(10)})
            result = Suite.bank(fake, "baseline")
            launch = commands[0]
            self.assertIn("--detach", launch)
            self.assertNotIn("--rm", launch)
            self.assertEqual(commands[-2][0:2], ["docker", "logs"])
            self.assertEqual(commands[-1][0:3], ["docker", "rm", "-f"])
            self.assertEqual(commands[-2][-1], commands[-1][-1])
            self.assertEqual((path / 'baseline.log').read_text(), "benchmark stdout")
            self.assertEqual(result['bank']['audits'], 5)

    def test_fault_window_timestamp_comparison_handles_docker_nanoseconds(self):
        parse = module['timestamp']
        self.assertLess(parse('2026-11-30T19:35:00.123456+00:00'), parse('2026-11-30T19:35:40.123456789Z'))

    def test_leader_lookup_never_launches_a_container(self):
        paths = []
        def api(path):
            paths.append(path)
            return {"range": {"id": 1, "leaderId": 3}}
        # Deliberately has no command() method: reintroducing a Docker/Compose
        # leader probe fails this regression rather than silently serializing.
        fake = types.SimpleNamespace(api=api)
        self.assertEqual(Suite.leader(fake), "kv3")
        self.assertEqual(paths, ["/api/metadata/lookup?key=b-acct-000"])

    def test_invalid_leader_is_never_faulted(self):
        for leader in (0, 4, "3", True, None):
            fake = types.SimpleNamespace(api=lambda path: {"range": {"id": 1, "leaderId": leader}})
            with self.assertRaises(RuntimeError):
                Suite.leader(fake)

    def test_partition_cleanup_retains_original_ip_and_alias(self):
        commands = []
        state = {"NetworkSettings": {"Networks": {"kvstore_kvnet": {
            "IPAddress": "172.28.0.13", "Aliases": ["kv3", "kv3"]}}}}
        def command(argv):
            commands.append(argv)
            return json.dumps([{"Labels": {"com.docker.compose.network": "kvnet"}}])
        fake = types.SimpleNamespace(containers={"kv3": "owned-container"},
                                     inspect=lambda service: state, command=command)
        inject, cleanup = Suite.fault(fake, "kv-partition", "kv3")
        self.assertEqual(inject, ["docker", "network", "disconnect", "kvstore_kvnet", "owned-container"])
        state["NetworkSettings"]["Networks"] = {}
        cleanup()
        self.assertEqual(commands[-1], ["docker", "network", "connect", "--ip", "172.28.0.13",
                                       "--alias", "kv3", "kvstore_kvnet", "owned-container"])

    def test_bank_classifier_rejects_false_passes(self):
        valid = dict(correctness="OK", ok=20, errors=0, details="5 audits, 0 violations, 4 aborted transfers")
        self.assertEqual(check_bank(valid)["audits"], 5)
        for changed in (dict(correctness="SKIPPED"), dict(correctness="UNKNOWN"), dict(ok=4),
                        dict(details="0 audits, 0 violations, 4 aborted transfers"),
                        dict(details="5 audits, 1 violations, 4 aborted transfers")):
            with self.assertRaises(AssertionError):
                check_bank(dict(valid, **changed))


if __name__ == "__main__":
    unittest.main()
