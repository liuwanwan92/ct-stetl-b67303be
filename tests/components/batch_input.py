# Test-only Input emitting a deterministic batch sequence.
#
# Drives the split/merge integrity regression tests with controllable batch counts,
# mid-stream failure, and an optional empty final batch.

from stetl.component import Config
from stetl.input import Input
from stetl.packet import FORMAT


class BatchTestInput(Input):
    """
    Test-only source: emits ``batch_count`` deterministic batches, one per read().
    Sets end_of_doc on every batch and end_of_stream on the last. Optionally raises
    at ``fail_at_batch`` (1-based) or makes the last batch empty (data=None).

    produces=FORMAT.any
    """

    @Config(ptype=int, default=3, required=False)
    def batch_count(self):
        """Number of batches to emit."""
        pass

    @Config(ptype=int, default=0, required=False)
    def fail_at_batch(self):
        """1-based batch index at which to raise (0 = never)."""
        pass

    @Config(ptype=bool, default=False, required=False)
    def last_batch_empty(self):
        """If True, the final batch carries data=None (empty packet)."""
        pass

    def __init__(self, configdict, section):
        Input.__init__(self, configdict, section, produces=FORMAT.any)
        self._emitted = 0

    def init(self):
        # Reset per run so repeated executions start fresh.
        self._emitted = 0

    def read(self, packet):
        self._emitted += 1
        idx = self._emitted

        if self.fail_at_batch and idx == self.fail_at_batch:
            raise RuntimeError('%s injected failure at batch %d' % (self.section, idx))

        is_last = idx >= self.batch_count
        if is_last and self.last_batch_empty:
            packet.data = None
        else:
            packet.data = 'batch-%d' % idx

        packet.set_end_of_doc()
        if is_last:
            packet.set_end_of_stream()

        return packet
