# Test-only pipeline components for regression testing.
#
# These components are NOT part of the main Stetl framework.
# They exist solely to drive and observe pipelines in automated tests.
#
# Components:
#   MemoryInput      - produces packets from an in-memory list
#   CountingInput    - produces a configurable number of synthetic packets
#   TrackingOutput   - terminal output that records every packet for assertion
#   FailingFilter    - filter that raises after N invocations
#   FailingOutput    - output that raises after N invocations
#   DropEmptyFilter  - filter that silently drops packets with data=None
#

import copy

from stetl.input import Input
from stetl.output import Output
from stetl.filter import Filter
from stetl.packet import FORMAT


# ---------------------------------------------------------------------------
# Inputs
# ---------------------------------------------------------------------------

class MemoryInput(Input):
    """
    Produces one Packet per item from an in-memory list.

    Config::

        [my_input]
        class = tests.test_helpers.MemoryInput
        items = alpha, beta, gamma          # comma-separated strings
        trailing_empties = 0                # empty packets appended at the end
    """

    def __init__(self, configdict, section):
        Input.__init__(self, configdict, section, produces=FORMAT.any)
        raw = self.cfg.get('items', '')
        self._items = [s.strip() for s in raw.split(',') if s.strip()] if raw else []
        self._trailing_empties = self.cfg.get_int('trailing_empties', 0)
        self._index = 0
        self._empties_emitted = 0

    def read(self, packet):
        if self._index < len(self._items):
            packet.data = self._items[self._index]
            self._index += 1
            # Mark end-of-doc on every item for batch-oriented downstream
            packet.set_end_of_doc()
        elif self._empties_emitted < self._trailing_empties:
            # Emit an empty (data=None) packet — simulates empty trailing batch
            packet.data = None
            packet.set_end_of_doc()
            self._empties_emitted += 1
        else:
            packet.data = None
            packet.set_end_of_stream()

        return packet


class CountingInput(Input):
    """
    Produces ``count`` packets with string data ``item_0`` .. ``item_{count-1}``.

    Config::

        [my_input]
        class = tests.test_helpers.CountingInput
        count = 5
    """

    def __init__(self, configdict, section):
        Input.__init__(self, configdict, section, produces=FORMAT.any)
        self._count = self.cfg.get_int('count', 5)
        self._current = 0

    def read(self, packet):
        if self._current < self._count:
            packet.data = 'item_%d' % self._current
            packet.set_end_of_doc()
            self._current += 1
        else:
            packet.data = None
            packet.set_end_of_stream()
        return packet


# ---------------------------------------------------------------------------
# Outputs
# ---------------------------------------------------------------------------

class TrackingOutput(Output):
    """
    Terminal output that records every packet for post-run assertion.

    Use ``get_instance(section)`` after chain assembly to retrieve the instance
    created by the config, then inspect ``items``, ``write_count``, etc.

    Config::

        [my_output]
        class = tests.test_helpers.TrackingOutput
    """

    _instances = {}

    def __init__(self, configdict, section):
        Output.__init__(self, configdict, section, consumes=FORMAT.any)
        self.items = []
        self.eos_received = False
        self.eod_count = 0
        self.empty_count = 0
        self.write_count = 0
        self.exit_called = False
        self._invoke_total = 0
        TrackingOutput._instances[section] = self

    def write(self, packet):
        self._invoke_total += 1

        if packet.is_end_of_stream():
            self.eos_received = True
        if packet.is_end_of_doc():
            self.eod_count += 1

        if packet.data is not None:
            self.write_count += 1
            # Deep-copy so downstream consume() can't mutate our record
            self.items.append(copy.deepcopy(packet.data))
        else:
            # EoS packets always have data=None; don't double-count them as "empty"
            if not packet.is_end_of_stream():
                self.empty_count += 1

        return packet

    def exit(self):
        self.exit_called = True

    # -- inspection helpers ------------------------------------------------

    def reset(self):
        """Clear all recorded state (useful between re-runs)."""
        self.items = []
        self.eos_received = False
        self.eod_count = 0
        self.empty_count = 0
        self.write_count = 0
        self.exit_called = False
        self._invoke_total = 0

    @classmethod
    def get_instance(cls, section):
        return cls._instances.get(section)

    @classmethod
    def clear_instances(cls):
        cls._instances.clear()


# ---------------------------------------------------------------------------
# Failure-simulation components
# ---------------------------------------------------------------------------

class PipelineTestError(Exception):
    """Raised by FailingFilter / FailingOutput for controlled failure tests."""
    pass


class FailingFilter(Filter):
    """
    Pass-through filter that raises ``PipelineTestError`` after ``fail_after``
    successful invocations.  Use to test error propagation and branch cleanup.

    Config::

        [fail_at_3]
        class = tests.test_helpers.FailingFilter
        fail_after = 2
    """

    _instances = {}

    def __init__(self, configdict, section):
        Filter.__init__(self, configdict, section, consumes=FORMAT.any, produces=FORMAT.any)
        self.fail_after = self.cfg.get_int('fail_after', 3)
        self._invocation_count = 0
        self.failed = False
        FailingFilter._instances[section] = self

    def invoke(self, packet):
        self._invocation_count += 1
        if self._invocation_count > self.fail_after:
            self.failed = True
            raise PipelineTestError(
                'FailingFilter [%s] failed at invocation %d'
                % (self.section, self._invocation_count)
            )
        return packet

    @classmethod
    def get_instance(cls, section):
        return cls._instances.get(section)

    @classmethod
    def clear_instances(cls):
        cls._instances.clear()


class FailingOutput(Output):
    """
    Output that raises ``PipelineTestError`` after ``fail_after`` successful writes.

    Config::

        [fail_out]
        class = tests.test_helpers.FailingOutput
        fail_after = 2
    """

    _instances = {}

    def __init__(self, configdict, section):
        Output.__init__(self, configdict, section, consumes=FORMAT.any)
        self.fail_after = self.cfg.get_int('fail_after', 3)
        self._write_count = 0
        self.items = []
        self.failed = False
        FailingOutput._instances[section] = self

    def write(self, packet):
        self._write_count += 1
        if packet.data is not None:
            self.items.append(copy.deepcopy(packet.data))
        if self._write_count > self.fail_after:
            self.failed = True
            raise PipelineTestError(
                'FailingOutput [%s] failed at write %d'
                % (self.section, self._write_count)
            )
        return packet

    @classmethod
    def get_instance(cls, section):
        return cls._instances.get(section)

    @classmethod
    def clear_instances(cls):
        cls._instances.clear()


# ---------------------------------------------------------------------------
# Filter utilities
# ---------------------------------------------------------------------------

class DropEmptyFilter(Filter):
    """
    Drops packets whose ``data`` is ``None`` (does NOT forward them downstream).

    Simulates the "filter that drops empty packets" pattern that commonly
    appears in real pipelines and can cause off-by-one errors at batch
    boundaries.  End-of-stream packets are always propagated so the chain
    terminates correctly.

    Config::

        [drop_empty]
        class = tests.test_helpers.DropEmptyFilter
    """

    def __init__(self, configdict, section):
        Filter.__init__(self, configdict, section, consumes=FORMAT.any, produces=FORMAT.any)

    def process(self, packet):
        """Override to short-circuit downstream when data is empty."""
        packet.component = self

        if packet.data is None and not packet.is_end_of_stream():
            # Swallow this packet — downstream chain is NOT invoked.
            # EoS packets always pass through so the chain terminates.
            self._invoke_count += 1
            return packet

        # Normal path: delegate to the standard Component.process()
        # which increments _invoke_count once internally.
        return super(DropEmptyFilter, self).process(packet)
