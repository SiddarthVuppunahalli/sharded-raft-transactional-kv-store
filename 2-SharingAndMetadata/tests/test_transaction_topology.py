"""Structural map changes and Begin are fenced by the same metadata Raft log."""
import tempfile
import unittest

from backend.sharing.metadata import MetadataStore, range_binding


class TopologyTests(unittest.TestCase):
    def setUp(self):
        self.directory=tempfile.TemporaryDirectory()
        self.store=MetadataStore(self.directory.name)
        self.ranges=[dict(id=1,startKey=None,endKey="m",replicaIds=[1,2,3],leaderId=1),
                     dict(id=2,startKey="m",endKey=None,replicaIds=[1,2,3],leaderId=2)]
        self.apply("replace_ranges",expectedVersion=0,ranges=self.ranges)

    def tearDown(self):
        self.store.close();self.directory.cleanup()

    def apply(self,kind,**fields):
        index=self.store.append_local(1,{"kind":"command","command":dict(type=kind,**fields)})
        self.store.set_commit_index(index)
        return self.store.apply_committed()[index]

    def begin(self,ranges=None):
        return self.apply("txn_begin",txnId="bound",participants=[1,2],requestHash="a"*64,
                          participantRanges=self.ranges if ranges is None else ranges)

    def test_begin_binds_the_exact_current_physical_descriptors(self):
        r=self.begin()
        self.assertEqual(r['participantRanges'],[range_binding(item) for item in self.ranges])
        reordered=[dict(item,replicaIds=[3,2,1]) for item in reversed(self.ranges)]
        self.assertEqual(self.begin(reordered),r)
        bad=[dict(self.ranges[0],endKey="g"),self.ranges[1]]
        self.assertIsInstance(self.begin(bad),str)
        self.assertEqual(self.store.transaction('bound'),r)

    def test_stale_begin_is_rejected_before_allocating_a_timestamp(self):
        self.apply("set_replicas",expectedVersion=1,rangeId=1,replicaIds=[1,2],leaderId=1)
        self.assertIn('topology conflict',self.begin())
        self.assertIsNone(self.store.transaction('bound'))
        self.assertEqual(self.apply('next_timestamp'),1)

    def test_bound_begin_prevents_split_and_replica_change(self):
        self.begin()
        before=self.store.snapshot()
        split=[dict(self.ranges[0],endKey='g'),dict(self.ranges[0],id=3,startKey='g')]
        self.assertIn('topology conflict',self.apply('replace_ranges',expectedVersion=1,removeRangeIds=[1],ranges=split))
        self.assertIn('topology conflict',self.apply('set_replicas',expectedVersion=1,rangeId=1,replicaIds=[1,2],leaderId=1))
        self.assertEqual(self.store.snapshot(),before)

    def test_completed_history_still_pins_snapshots_and_retries_across_restart(self):
        record=self.begin()
        self.apply('txn_decide',txnId='bound',status='COMMITTED')
        for rid in [1,2]:self.apply('txn_ack',txnId='bound',rangeId=rid)
        self.assertEqual(self.store.outstanding_transactions(),[])
        self.assertEqual(self.store.topology_pins(),dict(pinnedRangeIds=[1,2],policy="retained-history",onlineChangesSupported=False))
        self.store.close();self.store=MetadataStore(self.directory.name)
        self.assertIn('topology conflict',self.apply('set_replicas',expectedVersion=1,rangeId=2,replicaIds=[1,2],leaderId=1))
        self.assertEqual(self.begin()['startTimestamp'],record['startTimestamp'])

    def test_leader_changes_and_replica_reordering_remain_allowed(self):
        record=self.begin()
        self.assertIsInstance(self.apply('set_leader',expectedVersion=1,rangeId=1,leaderId=3),type(None))
        self.assertIsInstance(self.apply('set_replicas',expectedVersion=2,rangeId=1,replicaIds=[3,1,2],leaderId=3),type(None))
        self.assertEqual(self.begin(),record)
        self.assertEqual(self.store.snapshot()['version'],3)

    def test_bindings_must_cover_the_complete_participant_set(self):
        for supplied in [[],[self.ranges[0]],[self.ranges[0],self.ranges[0]],None]:
            value=self.apply('txn_begin',txnId='bad',participants=[1,2],requestHash='a'*64,participantRanges=supplied)
            self.assertIsInstance(value,str)
            self.assertIsNone(self.store.transaction('bad'))

    def test_legacy_history_also_blocks_structural_changes(self):
        self.apply('txn_begin',txnId='legacy',participants=[1],requestHash='b'*64)
        self.assertIn('topology conflict',self.apply('set_replicas',expectedVersion=1,rangeId=1,replicaIds=[2,3],leaderId=2))
        # A disjoint range without retained transaction history can change.
        self.assertIsNone(self.apply('set_replicas',expectedVersion=1,rangeId=2,replicaIds=[2,3],leaderId=2))

    def test_split_allowed_once_history_is_complete(self):
        self.begin()
        self.apply('txn_decide',txnId='bound',status='COMMITTED')
        self.apply('txn_ack',txnId='bound',rangeId=1)
        split=[dict(self.ranges[0],endKey='g'),dict(self.ranges[0],id=3,startKey='g')]
        self.apply('txn_ack',txnId='bound',rangeId=2)
        self.assertIsNone(self.apply('replace_ranges',expectedVersion=1,removeRangeIds=[1],ranges=split))
        ids=[r['id'] for r in self.store.snapshot()['ranges']]
        self.assertEqual(ids,[1,3,2])
        # Moving the start of a pinned range, or changing replicas, stays fenced.
        moved=[dict(self.ranges[0],endKey='c'),dict(id=3,startKey='c',endKey='m',replicaIds=[1,2,3],leaderId=1)]
        self.assertIn('topology conflict',self.apply('replace_ranges',expectedVersion=2,removeRangeIds=[1,3],ranges=moved))
        self.assertIn('topology conflict',self.apply('set_replicas',expectedVersion=2,rangeId=1,replicaIds=[1,2],leaderId=1))

    def test_split_rejected_while_transaction_is_open(self):
        self.begin()
        split=[dict(self.ranges[0],endKey='g'),dict(self.ranges[0],id=3,startKey='g')]
        self.assertIn('topology conflict',self.apply('replace_ranges',expectedVersion=1,removeRangeIds=[1],ranges=split))
        self.apply('txn_decide',txnId='bound',status='ABORTED')
        self.assertIn('topology conflict',self.apply('replace_ranges',expectedVersion=1,removeRangeIds=[1],ranges=split))
        for rid in [1,2]:self.apply('txn_ack',txnId='bound',rangeId=rid)
        self.assertIsNone(self.apply('replace_ranges',expectedVersion=1,removeRangeIds=[1],ranges=split))


if __name__=='__main__':unittest.main()
