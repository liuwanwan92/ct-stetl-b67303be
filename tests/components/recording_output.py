# Test-only Output that records every write, for per-branch ETL assertions.
#
# Used by the split/merge integrity regression tests to detect lost or duplicated
# batches and to observe batch-end / empty-data / cleanup signals per branch.

from stetl.component import Config
from stetl.output import Output
from stetl.packet import FORMAT


class RecordingOutput(Output):
    """
    Test-only sink: records each written Packet so tests can assert per-branch
    batch counts and detect lost or duplicated writes. Unlike StandardOutput it
    also records empty (data is None) packets, so empty batches stay observable.

    consumes=FORMAT.any
    """

    @Config(ptype=int, default=0, required=False)
    def fail_at_round(self):
        """1-based write round at which to raise (0 = never). Models a downstream write failure."""
        pass

    def __init__(self, configdict, section):
        Output.__init__(self, configdict, section, consumes=FORMAT.any)
        self.records = []
        self.exited = False
        self._round = 0

    def init(self):
        # Reset per run so repeated executions do not accumulate state.
        self.records = []
        self.exited = False
        self._round = 0

    def write(self, packet):
        self._round += 1

        # Optionally model a downstream failure. Raise *before* recording: the write did not happen.
        if self.fail_at_round and self._round == self.fail_at_round:
            raise RuntimeError('%s injected write failure at round %d' % (self.section, self._round))

        self.records.append({
            'data': packet.data,
            'end_of_doc': packet.end_of_doc,
            'end_of_stream': packet.end_of_stream,
            'is_empty': packet.data is None,
        })
        return packet

    def exit(self):
        self.exited = True

    @property
    def data_writes(self):
        return [r for r in self.records if not r['is_empty']]

    @property
    def eod_count(self):
        return len([r for r in self.records if r['end_of_doc']])

    @property
    def eos_count(self):
        return len([r for r in self.records if r['end_of_stream']])
