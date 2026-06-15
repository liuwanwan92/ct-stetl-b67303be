# Regression tests for per-branch data integrity in Splitter (fan-out) chains.
#
# These lock down the failure mode where a chain "finishes" but one branch silently
# loses batches while another duplicates a write. The existing splitter test
# (tests/outputs/test_split_outputs.py) only checks the *combined* output count, which
# cannot detect such per-branch divergence. Here each branch ends in its own recording
# sink so batch sequences, batch-end signals, empty packets and post-failure cleanup
# can all be asserted per branch.

import os

from stetl.etl import ETL
from stetl.splitter import Splitter
from tests.components.batch_input import BatchTestInput
from tests.components.drop_empty_filter import DropEmptyFilter
from tests.components.recording_output import RecordingOutput
from tests.stetl_test_case import StetlTestCase


class SplitIntegrityTest(StetlTestCase):
    """Per-branch integrity regression tests for the Splitter."""

    def _chain(self, cfg, index=0):
        curr_dir = os.path.dirname(os.path.realpath(__file__))
        etl = ETL({'config_file': os.path.join(curr_dir, 'components', 'configs', cfg)})
        return StetlTestCase.get_chain(etl, index=index)

    def test_instance(self):
        chain = self._chain('split_integrity.cfg', 0)
        self.assertIsInstance(chain.first_comp, BatchTestInput)
        splitter = chain.first_comp.next
        self.assertIsInstance(splitter, Splitter)
        self.assertEqual(len(splitter.next), 2)
        self.assertIsInstance(splitter.next[0], RecordingOutput)
        self.assertIsInstance(splitter.next[1], RecordingOutput)

    def test_branch_parity(self):
        # The core regression: every branch must receive the identical batch sequence.
        # A combined line-count check would pass even if branch A dropped a batch while
        # branch B duplicated one; this batch-for-batch comparison would not.
        chain = self._chain('split_integrity.cfg', 0)
        chain.run()
        splitter = chain.first_comp.next
        sink_a, sink_b = splitter.next[0], splitter.next[1]

        self.assertEqual([r['data'] for r in sink_a.records], ['batch-1', 'batch-2', 'batch-3'])
        self.assertEqual(sink_a.records, sink_b.records)
        self.assertEqual(len(sink_a.records), 3)

    def test_batch_end_signals(self):
        chain = self._chain('split_integrity.cfg', 0)
        chain.run()
        splitter = chain.first_comp.next

        for sink in (splitter.next[0], splitter.next[1]):
            self.assertEqual(sink.eod_count, 3)   # end_of_doc on every batch
            self.assertEqual(sink.eos_count, 1)   # end_of_stream exactly once
            self.assertTrue(sink.records[-1]['end_of_stream'])

    def test_last_batch_empty(self):
        # An empty final batch must be delivered (and observable) on every branch,
        # not silently dropped or duplicated.
        chain = self._chain('split_integrity.cfg', 1)
        chain.run()
        splitter = chain.first_comp.next
        sink_a, sink_b = splitter.next[0], splitter.next[1]

        for sink in (sink_a, sink_b):
            self.assertEqual(len(sink.records), 3)
            self.assertEqual(len(sink.data_writes), 2)
            self.assertTrue(sink.records[-1]['is_empty'])
            self.assertTrue(sink.records[-1]['end_of_stream'])
        self.assertEqual(sink_a.records, sink_b.records)

    def test_drop_empty_divergence(self):
        # When a "drop empty packets" filter sits on only one branch, that branch ends
        # up with fewer packets. This documents the divergence precisely: data-bearing
        # writes still match, and the difference is exactly the dropped empty packet.
        chain = self._chain('split_integrity.cfg', 2)
        chain.run()
        splitter = chain.first_comp.next
        self.assertIsInstance(splitter.next[0], DropEmptyFilter)
        sink_a = splitter.next[0].get_last()   # behind the DropEmptyFilter
        sink_b = splitter.next[1]

        self.assertEqual(len(sink_a.records), 2)
        self.assertEqual(len(sink_b.records), 3)
        self.assertEqual(len(sink_a.data_writes), len(sink_b.data_writes))
        self.assertEqual(len(sink_a.records), len(sink_b.data_writes))
        self.assertEqual(len([r for r in sink_a.records if r['is_empty']]), 0)
        self.assertEqual(len([r for r in sink_b.records if r['is_empty']]), 1)

    def test_repeated_execution(self):
        # Re-running the same chain must reset per-branch state and reproduce the exact
        # same results, never accumulating across runs.
        chain = self._chain('split_integrity.cfg', 0)
        chain.run()
        splitter = chain.first_comp.next
        first_a = list(splitter.next[0].records)
        first_b = list(splitter.next[1].records)

        chain.run()
        self.assertEqual(splitter.next[0].records, first_a)
        self.assertEqual(splitter.next[1].records, first_b)
        self.assertEqual(len(splitter.next[0].records), 3)

    def test_midstream_failure_in_source(self):
        # The source raises mid-stream. The chain aborts, but only the batches before
        # the failure were delivered (to every branch), and every branch still received
        # its cleanup (exit) via Chain.run's finally block.
        chain = self._chain('split_failure.cfg', 0)
        with self.assertRaises(RuntimeError):
            chain.run()
        splitter = chain.first_comp.next
        sink_a, sink_b = splitter.next[0], splitter.next[1]

        self.assertEqual([r['data'] for r in sink_a.records], ['batch-1'])
        self.assertEqual([r['data'] for r in sink_b.records], ['batch-1'])
        self.assertTrue(sink_a.exited)
        self.assertTrue(sink_b.exited)

    def test_failure_in_one_branch(self):
        # One branch's sink raises during a round. The failing branch did not record
        # that round, and the sibling branch (reached after the failing one) never saw
        # the round at all. Both branches still get their cleanup.
        chain = self._chain('split_failure.cfg', 1)
        with self.assertRaises(RuntimeError):
            chain.run()
        splitter = chain.first_comp.next
        sink_a_fail, sink_b = splitter.next[0], splitter.next[1]

        self.assertEqual([r['data'] for r in sink_a_fail.records], ['batch-1'])
        self.assertEqual([r['data'] for r in sink_b.records], ['batch-1'])
        self.assertTrue(sink_a_fail.exited)
        self.assertTrue(sink_b.exited)
