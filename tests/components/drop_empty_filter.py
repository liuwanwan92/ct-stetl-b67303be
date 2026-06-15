# Test-only Filter that drops empty Packets before they reach downstream Components.
#
# Models the "drops empty packets" step that, when present on only some branches,
# causes per-branch batch counts to diverge.

from stetl.filter import Filter
from stetl.packet import FORMAT


class DropEmptyFilter(Filter):
    """
    Test-only filter: passes data through, but drops empty (data is None) Packets.

    Uses the framework-native mechanism: returning False from after_invoke stops the
    chain from proceeding to the next Component for that round (see Component.process).
    """

    def __init__(self, configdict, section):
        Filter.__init__(self, configdict, section, consumes=FORMAT.any, produces=FORMAT.any)

    def after_invoke(self, packet):
        # Drop the packet (do not proceed downstream) when it carries no data.
        return packet.data is not None
