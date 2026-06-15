18_pipeline_regression
======================

Minimal configuration demonstrating the three scenarios most likely to
cause "task looks done but data is silently wrong" bugs in long data-sync
pipelines.

Scenarios
---------

1. **Idempotent re-run** (`Chain 1`)
   Same input is split to two outputs.  Run twice — both outputs must
   match exactly.  Catches state leaks (counters, buffers, file handles)
   between runs.

2. **Mid-pipeline error** (`Chain 2`)
   One branch has a filter that can fail after N items.  The other
   branch must retain all data written before the failure, and
   ``do_exit()`` must still run on every component (cleanup / close).

3. **Empty last batch** (`Chain 3`)
   Input emits trailing empty packets (simulating an empty final batch).
   A filter drops them, but the end-of-stream signal must still reach
   all downstream outputs so the chain terminates cleanly.

Test components
---------------

The config uses ``NullFilter`` so it can be run directly with
``stetl -c etl.cfg``.  For actual regression testing, replace with
the test helpers from ``tests/test_helpers.py``:

* ``TrackingOutput``   — records every packet for assertion
* ``FailingFilter``    — raises after N invocations
* ``DropEmptyFilter``  — swallows data=None packets, propagates EoS

See ``tests/test_pipeline_regression.py`` for the full test suite.

Run
---

::

    cd examples/basics/18_pipeline_regression
    sh etl.sh

Or via the test suite::

    nose2 tests.test_pipeline_regression
