"""
Regression tests for pipeline data-integrity edge cases.

Covers the failure modes that commonly slip through basic unit tests:

* Splitter fan-out parity  — every branch gets exactly the same data
* Empty last batch         — trailing empty packets don't cause off-by-one
* Branch failure           — one branch errors, others' data is preserved
* Merger fan-in            — all inputs' data arrives, EoS only after ALL done
* Merger with empty trail  — asymmetric EoS timing
* Idempotent re-run        — running twice produces identical output
* Merger + filter + output — empty-packet-dropping filter in merger sub-chains
* Empty-filter propagation — EoS survives a filter that swallows empty packets

Run with:
    nose2 tests.test_pipeline_regression
    # or
    python -m pytest tests/test_pipeline_regression.py -v
"""

import os
import unittest

from stetl.etl import ETL
from stetl.merger import Merger
from stetl.splitter import Splitter
from stetl.filters.trackingfilter import TrackingFilter
from tests.stetl_test_case import StetlTestCase
from tests.test_helpers import (
    TrackingOutput, FailingFilter, PipelineTestError,
)


_CFG_DIR = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'configs')


def _etl(cfg_name):
    """Build an ETL instance from a config file in tests/configs/."""
    return ETL({'config_file': os.path.join(_CFG_DIR, cfg_name)})


def _clear_all():
    """Reset every class-level instance registry between tests."""
    TrackingOutput.clear_instances()
    TrackingFilter.clear_instances()
    FailingFilter.clear_instances()


# =========================================================================
# 1. Splitter fan-out parity
# =========================================================================

class TestSplitterFanOut(StetlTestCase):
    """
    Splitter must deliver identical data to every branch.
    No branch should miss a batch or receive a duplicate.

    Chain:  CountingInput(5) | (TrackingFilter | TrackingOutput)
                              (TrackingFilter | TrackingOutput)
    """

    def setUp(self):
        super().setUp()
        _clear_all()
        self.etl = _etl('regression_splitter_fanout.cfg')

    def test_all_branches_receive_same_data(self):
        chain = self.get_chain(self.etl)
        chain.run()

        out_a = TrackingOutput.get_instance('output_a')
        out_b = TrackingOutput.get_instance('output_b')

        # --- data parity ---
        self.assertEqual(len(out_a.items), 5,
                         'branch_a should receive exactly 5 items')
        self.assertEqual(len(out_b.items), 5,
                         'branch_b should receive exactly 5 items')
        self.assertEqual(out_a.items, out_b.items,
                         'both branches must have identical data')

        # --- no spurious writes from empty packets ---
        self.assertEqual(out_a.empty_count, 0)
        self.assertEqual(out_b.empty_count, 0)

        # --- signal propagation ---
        self.assertTrue(out_a.eos_received,
                        'EoS must reach branch_a')
        self.assertTrue(out_b.eos_received,
                        'EoS must reach branch_b')

    def test_tracking_filters_see_all_packets(self):
        chain = self.get_chain(self.etl)
        chain.run()

        filt_a = TrackingFilter.get_instance('filter_a')
        filt_b = TrackingFilter.get_instance('filter_b')

        # Each filter sees: 5 data packets + 1 EoS packet = 6
        self.assertEqual(filt_a.packet_count, 6)
        self.assertEqual(filt_b.packet_count, 6)

        # Both filters saw exactly 1 EoS
        self.assertEqual(filt_a.eos_count, 1)
        self.assertEqual(filt_b.eos_count, 1)

    def test_structure_is_splitter(self):
        chain = self.get_chain(self.etl)
        # The second node should be a Splitter
        splitter = chain.get_by_class(Splitter)
        self.assertIsNotNone(splitter)
        self.assertEqual(len(splitter.next), 2)

    def test_exit_called_on_all_components(self):
        chain = self.get_chain(self.etl)
        chain.run()

        # do_exit must have run for all tracking components
        filt_a = TrackingFilter.get_instance('filter_a')
        filt_b = TrackingFilter.get_instance('filter_b')
        out_a = TrackingOutput.get_instance('output_a')
        out_b = TrackingOutput.get_instance('output_b')

        self.assertTrue(filt_a.exit_called)
        self.assertTrue(filt_b.exit_called)
        self.assertTrue(out_a.exit_called)
        self.assertTrue(out_b.exit_called)


# =========================================================================
# 2. Empty last batch
# =========================================================================

class TestEmptyLastBatch(StetlTestCase):
    """
    Trailing empty (data=None) packets must not produce spurious writes.

    Chain:  MemoryInput(5 items, 2 trailing empties)
            | (DropEmptyFilter | TrackingOutput) (TrackingOutput)
    """

    def setUp(self):
        super().setUp()
        _clear_all()
        self.etl = _etl('regression_empty_last_batch.cfg')

    def test_no_extra_writes_from_empty_packets(self):
        chain = self.get_chain(self.etl)
        chain.run()

        out_a = TrackingOutput.get_instance('output_a')
        out_b = TrackingOutput.get_instance('output_b')

        # branch_a has DropEmptyFilter: 5 real writes, empties dropped
        self.assertEqual(out_a.write_count, 5,
                         'branch_a should have exactly 5 real writes')
        self.assertEqual(out_a.empty_count, 0,
                         'DropEmptyFilter should prevent empty packets from reaching output_a')

        # branch_b has no filter: 5 writes + 2 empty passes
        self.assertEqual(out_b.write_count, 5,
                         'branch_b should have 5 real writes')
        self.assertEqual(out_b.empty_count, 2,
                         'branch_b sees 2 trailing empty packets')

    def test_eos_propagates_through_both_branches(self):
        chain = self.get_chain(self.etl)
        chain.run()

        out_a = TrackingOutput.get_instance('output_a')
        out_b = TrackingOutput.get_instance('output_b')

        self.assertTrue(out_a.eos_received,
                        'EoS must propagate even through DropEmptyFilter')
        self.assertTrue(out_b.eos_received)

    def test_all_data_present_no_duplicates(self):
        chain = self.get_chain(self.etl)
        chain.run()

        out_a = TrackingOutput.get_instance('output_a')
        out_b = TrackingOutput.get_instance('output_b')

        expected = ['a', 'b', 'c', 'd', 'e']
        self.assertEqual(out_a.items, expected)
        self.assertEqual(out_b.items, expected)


# =========================================================================
# 3. Branch failure
# =========================================================================

class TestBranchFailure(StetlTestCase):
    """
    When one splitter branch fails mid-stream:
    - The failure must be observable
    - The other branch's data written before the failure must be intact
    - do_exit() must still run (via finally block in Chain.run)

    Chain:  CountingInput(5) | (TrackingOutput) (FailingFilter | TrackingOutput)
    """

    def setUp(self):
        super().setUp()
        _clear_all()
        self.etl = _etl('regression_branch_failure.cfg')

    def test_failure_is_raised(self):
        chain = self.get_chain(self.etl)

        with self.assertRaises(PipelineTestError):
            chain.run()

    def test_surviving_branch_data_preserved(self):
        chain = self.get_chain(self.etl)

        try:
            chain.run()
        except PipelineTestError:
            pass

        # branch_a (no failing filter) receives all invocations up to failure
        out_a = TrackingOutput.get_instance('output_a')

        # Splitter processes children sequentially: output_a first, then fail_filter|output_b.
        # When fail_filter fails on invocation 3, the Splitter is in the middle of round 3.
        # output_a already processed round 3 (it's first in the child list).
        self.assertGreaterEqual(len(out_a.items), 3,
                                'branch_a should have at least 3 items before failure')

    def test_failing_filter_records_failure(self):
        chain = self.get_chain(self.etl)

        try:
            chain.run()
        except PipelineTestError:
            pass

        fail = FailingFilter.get_instance('fail_filter')
        self.assertTrue(fail.failed,
                        'FailingFilter should record that it failed')

    def test_branch_b_partial_data(self):
        """branch_b's output should have the items written before the failure."""
        chain = self.get_chain(self.etl)

        try:
            chain.run()
        except PipelineTestError:
            pass

        out_b = TrackingOutput.get_instance('output_b')
        fail = FailingFilter.get_instance('fail_filter')

        # FailingFilter fails on invocation 3 (fail_after=2, so >2 triggers).
        # output_b receives writes for invocations 1 and 2.
        self.assertEqual(len(out_b.items), 2,
                         'branch_b should have exactly 2 items (before failure)')
        self.assertTrue(fail.failed)


# =========================================================================
# 4. Merger fan-in completeness
# =========================================================================

class TestMergerFanIn(StetlTestCase):
    """
    Merger must deliver ALL data from ALL inputs to the shared output.
    EoS is declared only after every input has signalled EoS.

    Chain 0:  (MemoryInput(3)) (MemoryInput(5)) | TrackingOutput
    Chain 1:  (MemoryInput(3) | TrackingFilter) (MemoryInput(5) | TrackingFilter)
              | TrackingOutput
    """

    def setUp(self):
        super().setUp()
        _clear_all()
        self.etl = _etl('regression_merger_fanin.cfg')

    def test_all_data_arrives_plain(self):
        """Chain 0: plain merger, no sub-chain filters."""
        chain = self.get_chain(self.etl, index=0)
        chain.run()

        out = TrackingOutput.get_instance('output_merged')

        # 3 items from input_a + 5 from input_b = 8 total
        self.assertEqual(len(out.items), 8,
                         'merger must deliver all 8 items')

        # Verify all expected items present (order: interleaved by merger rounds)
        all_items = set(out.items)
        expected = {'a1', 'a2', 'a3', 'b1', 'b2', 'b3', 'b4', 'b5'}
        self.assertEqual(all_items, expected)

    def test_merger_end_count_zero_after_run(self):
        """After all inputs are exhausted, merger.end_count must be 0."""
        chain = self.get_chain(self.etl, index=0)
        chain.run()

        merger = chain.get_by_class(Merger)
        self.assertEqual(merger.end_count, 0,
                         'merger.end_count must reach 0 when all inputs done')

    def test_eos_received_exactly_once(self):
        chain = self.get_chain(self.etl, index=0)
        chain.run()

        out = TrackingOutput.get_instance('output_merged')
        self.assertTrue(out.eos_received)
        # EoS packets have data=None but are excluded from empty_count
        # by TrackingOutput; they are NOT spurious empty batches
        self.assertEqual(out.empty_count, 0,
                         'no empty (non-EoS) packets should reach output')

    def test_all_data_arrives_with_subchain_filters(self):
        """Chain 1: merger with tracking filters in sub-chains."""
        chain = self.get_chain(self.etl, index=1)
        chain.run()

        out = TrackingOutput.get_instance('output_merged2')
        self.assertEqual(len(out.items), 8)

        # Verify sub-chain tracking filters saw their respective data
        filt_a = TrackingFilter.get_instance('filter_a')
        filt_b = TrackingFilter.get_instance('filter_b')

        self.assertEqual(len(filt_a.data_list), 3,
                         'filter_a sees 3 items from input_a')
        self.assertEqual(len(filt_b.data_list), 5,
                         'filter_b sees 5 items from input_b')

    def test_structure_is_merger(self):
        chain = self.get_chain(self.etl, index=0)
        merger = chain.get_by_class(Merger)
        self.assertIsNotNone(merger)
        self.assertEqual(len(merger.children), 2)


# =========================================================================
# 5. Merger with asymmetric empty trailing data
# =========================================================================

class TestMergerWithEmptyEnd(StetlTestCase):
    """
    When one input ends with trailing empty packets, the merger must
    still correctly track EoS from each input and produce the right total.

    Chain:  (MemoryInput(3 items)) (MemoryInput(2 items, 1 trailing empty))
            | TrackingOutput
    """

    def setUp(self):
        super().setUp()
        _clear_all()
        self.etl = _etl('regression_merger_empty_end.cfg')

    def test_all_real_data_arrives(self):
        chain = self.get_chain(self.etl)
        chain.run()

        out = TrackingOutput.get_instance('output_merged')
        expected_items = {'a1', 'a2', 'a3', 'b1', 'b2'}
        self.assertEqual(set(out.items), expected_items)

    def test_empty_trailing_packet_not_counted_as_write(self):
        chain = self.get_chain(self.etl)
        chain.run()

        out = TrackingOutput.get_instance('output_merged')
        # 5 real items; empty packets (trailing empty + EoS packets) are not writes
        self.assertEqual(out.write_count, 5)

    def test_merger_completes_fully(self):
        chain = self.get_chain(self.etl)
        chain.run()

        merger = chain.get_by_class(Merger)
        self.assertEqual(merger.end_count, 0,
                         'merger must complete even with asymmetric empty trails')

        out = TrackingOutput.get_instance('output_merged')
        self.assertTrue(out.eos_received)


# =========================================================================
# 6. Idempotent re-run
# =========================================================================

class TestIdempotentRerun(StetlTestCase):
    """
    Running the same config twice (with fresh chain instances) must produce
    identical output.  Catches state leaks in registries, class-level caches,
    or side-effects that survive between runs.

    Chain:  CountingInput(10) | TrackingFilter | TrackingOutput
    """

    def setUp(self):
        super().setUp()
        _clear_all()

    def test_identical_output_on_second_run(self):
        # --- first run (fresh ETL + chain) ---
        etl1 = _etl('regression_rerun.cfg')
        chain1 = self.get_chain(etl1)
        chain1.run()

        out1 = TrackingOutput.get_instance('output_track')
        first_items = list(out1.items)
        first_write_count = out1.write_count
        first_eos = out1.eos_received

        # Clear all registries to simulate a clean start
        _clear_all()

        # --- second run (fresh ETL + chain) ---
        etl2 = _etl('regression_rerun.cfg')
        chain2 = self.get_chain(etl2)
        chain2.run()

        out2 = TrackingOutput.get_instance('output_track')
        self.assertEqual(len(out2.items), len(first_items),
                         'second run must produce same number of items')
        self.assertEqual(out2.items, first_items,
                         'second run items must be identical to first run')
        self.assertEqual(out2.write_count, first_write_count)
        self.assertEqual(out2.eos_received, first_eos)

    def test_tracking_filter_counters_match(self):
        # first run
        etl1 = _etl('regression_rerun.cfg')
        chain1 = self.get_chain(etl1)
        chain1.run()
        filt1 = TrackingFilter.get_instance('filter_track')
        first_packet_count = filt1.packet_count

        _clear_all()

        # second run
        etl2 = _etl('regression_rerun.cfg')
        chain2 = self.get_chain(etl2)
        chain2.run()
        filt2 = TrackingFilter.get_instance('filter_track')
        self.assertEqual(filt2.packet_count, first_packet_count,
                         'TrackingFilter packet count must be identical across runs')


# =========================================================================
# 7. Merger + DropEmptyFilter in sub-chains
# =========================================================================

class TestMergerWithDropEmptyFilter(StetlTestCase):
    """
    Merger with sub-chain filters that drop empty packets.
    Verifies that empty-packet dropping in sub-chains doesn't break
    merger EoS tracking or data completeness.

    Chain:  (MemoryInput(3) | DropEmptyFilter)
            (MemoryInput(2, trailing_empties=1) | DropEmptyFilter)
            | TrackingOutput
    """

    def setUp(self):
        super().setUp()
        _clear_all()
        self.etl = _etl('regression_full_pipeline.cfg')

    def test_all_real_data_arrives(self):
        chain = self.get_chain(self.etl)
        chain.run()

        out = TrackingOutput.get_instance('output_final')
        expected = {'a1', 'a2', 'a3', 'b1', 'b2'}
        self.assertEqual(set(out.items), expected,
                         'all 5 real items must arrive despite DropEmptyFilter in sub-chains')

    def test_empty_packets_filtered_before_output(self):
        chain = self.get_chain(self.etl)
        chain.run()

        out = TrackingOutput.get_instance('output_final')
        self.assertEqual(out.empty_count, 0,
                         'DropEmptyFilter should prevent empty packets from reaching output')

    def test_merger_completes(self):
        chain = self.get_chain(self.etl)
        chain.run()

        merger = chain.get_by_class(Merger)
        self.assertEqual(merger.end_count, 0)

        out = TrackingOutput.get_instance('output_final')
        self.assertTrue(out.eos_received,
                        'EoS must propagate even when sub-chain filters drop empty packets')


# =========================================================================
# 8. Empty-filter propagation: EoS survives
# =========================================================================

class TestEmptyFilterDropPropagation(StetlTestCase):
    """
    A DropEmptyFilter between two TrackingFilters must:
    - swallow empty packets (tracker_after sees fewer packets)
    - always propagate EoS (chain terminates correctly)

    Chain:  MemoryInput(3 items, 2 trailing empties)
            | TrackingFilter | DropEmptyFilter | TrackingFilter | TrackingOutput
    """

    def setUp(self):
        super().setUp()
        _clear_all()
        self.etl = _etl('regression_empty_filter_drop.cfg')

    def test_chain_terminates(self):
        """EoS must propagate through DropEmptyFilter."""
        chain = self.get_chain(self.etl)
        chain.run()

        out = TrackingOutput.get_instance('output_end')
        self.assertTrue(out.eos_received,
                        'EoS must survive the DropEmptyFilter')

    def test_empty_packets_dropped(self):
        chain = self.get_chain(self.etl)
        chain.run()

        before = TrackingFilter.get_instance('tracker_before')
        after = TrackingFilter.get_instance('tracker_after')

        # before: 3 data + 2 empty + 1 EoS = 6 total
        self.assertEqual(before.packet_count, 6)
        self.assertEqual(before.empty_count, 2)

        # after: 3 data + 1 EoS = 4 (the 2 empties were dropped)
        self.assertEqual(after.packet_count, 4)
        self.assertEqual(after.empty_count, 0)

    def test_data_integrity(self):
        chain = self.get_chain(self.etl)
        chain.run()

        out = TrackingOutput.get_instance('output_end')
        self.assertEqual(out.items, ['x', 'y', 'z'])
        self.assertEqual(out.write_count, 3)
        self.assertEqual(out.empty_count, 0)

    def test_eos_counts_match(self):
        chain = self.get_chain(self.etl)
        chain.run()

        before = TrackingFilter.get_instance('tracker_before')
        after = TrackingFilter.get_instance('tracker_after')

        self.assertEqual(before.eos_count, 1)
        self.assertEqual(after.eos_count, 1,
                         'exactly 1 EoS must propagate through DropEmptyFilter')


# =========================================================================
# Run
# =========================================================================

if __name__ == '__main__':
    unittest.main()
