# Pipeline inspection filter for tracking data flow and signals.
#
# Author: Stetl contributors
#

from stetl.util import Util
from stetl.filter import Filter
from stetl.packet import FORMAT

log = Util.get_log('trackingfilter')


class TrackingFilter(Filter):
    """
    Pass-through filter that records pipeline signals for observability.

    Use for debugging and testing to inspect how data flows through a pipeline.
    Tracks packet count, empty packets, end_of_stream and end_of_doc signals.

    Example config::

        [tracker]
        class = stetl.filters.trackingfilter.TrackingFilter

    consumes=FORMAT.any, produces=FORMAT.any
    """

    # Class-level registry so test code can locate instances by section name
    # after chain assembly from a config file.
    _instances = {}

    def __init__(self, configdict, section):
        Filter.__init__(self, configdict, section, consumes=FORMAT.any, produces=FORMAT.any)
        self.packet_count = 0
        self.empty_count = 0
        self.eos_count = 0
        self.eod_count = 0
        self.data_list = []
        self.exit_called = False
        TrackingFilter._instances[section] = self

    def invoke(self, packet):
        self.packet_count += 1

        if packet.is_end_of_stream():
            self.eos_count += 1
        if packet.is_end_of_doc():
            self.eod_count += 1

        if packet.data is None:
            # EoS packets always have data=None; don't double-count them as "empty"
            if not packet.is_end_of_stream():
                self.empty_count += 1
        else:
            # Store a lightweight snapshot so downstream consume() doesn't erase evidence
            self.data_list.append(str(packet.data))

        return packet

    def exit(self):
        self.exit_called = True

    # -- inspection helpers ------------------------------------------------

    def reset(self):
        """Clear all recorded state (useful between re-runs)."""
        self.packet_count = 0
        self.empty_count = 0
        self.eos_count = 0
        self.eod_count = 0
        self.data_list = []
        self.exit_called = False

    @classmethod
    def get_instance(cls, section):
        """Retrieve a previously created instance by config section name."""
        return cls._instances.get(section)

    @classmethod
    def clear_instances(cls):
        """Clear the instance registry."""
        cls._instances.clear()
