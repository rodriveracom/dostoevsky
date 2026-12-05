#!/usr/bin/env python3
"""The engine contract cases (cases/*.json), run by scripts/conformance.py; same arguments.

    python3 contracts/v1/engine/run.py --engine go=PATH/TO/dost-conform [--engine other=PATH] [--case NAME]
"""
import os
import sys

RUNNER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "scripts", "conformance.py")
os.execv(sys.executable, [sys.executable, RUNNER] + sys.argv[1:])
