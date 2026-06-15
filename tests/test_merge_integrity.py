# Regression tests for per-branch end-of-stream handling in Merger (fan-in) chains.
#
# The Merger tracks end-of-stream per child and deactivates each branch as it finishes
# (end_count drains to 0). These tests pin that bookkeeping plus the merged batch count,
# an empty final batch from one source, and repeat-run stability.

import os

from stetl.etl import ETL
from stetl.merger import Merger
from tests.components.batch_input import BatchTestInput
from tests.components.recording_output import RecordingOutput
from tests.stetl_test_case import StetlTestCase


class MergeIntegrityTest(StetlTestCase):
    """Per-branch integrity regression tests for the Merger."""

    def _chain(self, index=0):
        curr_dir = os.path.dirname(os.path.realpath(__file__))
        etl = ETL({'config_file': os.path.join(curr_dir, 'components', 'configs', 'merge_integrity.cfg')})
        return StetlTestCase.get_chain(etl, index=index)

    def test_instance(self):
        chain = self._chain(0)
        merger = chain.first_comp
        self.assertIsInstance(merger, Merger)
        self.assertEqual(len(merger.children), 2)
        self.assertEqual(merger.end_count, 2)
        self.assertIsInstance(merger.next, RecordingOutput)
        for child in merger.children:
            self.assertIsInstance(merger.first(child), BatchTestInput)

    def test_merged_batches_and_eos(self):
        chain = self._chain(0)
        merger = chain.first_comp
        chain.run()
        sink = merger.next

        # Each branch reached end-of-stream and was deactivated.
        self.assertEqual(merger.end_count, 0)
        # Every batch from both sources arrives exactly once: no loss, no duplication.
        self.assertEqual(len(sink.records), 6)
        self.assertEqual(
            sorted(r['data'] for r in sink.records),
            ['batch-1', 'batch-1', 'batch-2', 'batch-2', 'batch-3', 'batch-3'])

    def test_empty_last_batch_from_one_source(self):
        chain = self._chain(1)
        merger = chain.first_comp
        chain.run()
        sink = merger.next

        self.assertEqual(merger.end_count, 0)
        self.assertEqual(len(sink.records), 6)
        # Exactly one empty packet: the empty final batch of the second source.
        self.assertEqual(len(sink.data_writes), 5)
        self.assertEqual(len([r for r in sink.records if r['is_empty']]), 1)

    def test_repeated_execution(self):
        # A fresh chain per run (the framework builds a new Chain per run); results must
        # be identical across runs.
        sink1 = self._run_and_get_sink(0)
        first = sorted(r['data'] for r in sink1.records)

        sink2 = self._run_and_get_sink(0)
        second = sorted(r['data'] for r in sink2.records)

        self.assertEqual(first, second)
        self.assertEqual(len(sink2.records), 6)

    def _run_and_get_sink(self, index):
        chain = self._chain(index)
        chain.run()
        return chain.first_comp.next
