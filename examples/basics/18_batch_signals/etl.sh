#!/bin/sh
#
# Minimal example: batch-signal edge cases (parity, empty last batch, mid-way error)
# in split/fan-out chains. Components are self-contained in batchdemo/.
#
# Shortcut to call Stetl main.py with etl config.
#
stetl -c etl.cfg
