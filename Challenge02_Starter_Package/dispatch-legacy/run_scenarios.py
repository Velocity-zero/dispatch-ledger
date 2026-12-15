"""Usage: python run_scenarios.py ../sample_data/scenarios   (runs every scenario in-process, crash-free)"""
import glob
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from dispatch.runner import run_scenario  # noqa: E402

folder = sys.argv[1] if len(sys.argv) > 1 else "../sample_data/scenarios"
for path in sorted(glob.glob(os.path.join(folder, "*.json"))):
    sc = json.load(open(path, encoding="utf-8"))
    try:
        r = run_scenario(sc)
        print(sc["name"], r["state"]["orders"])
        print("   decisions:", r["state"]["decisions"])
    except Exception as e:  # noqa: BLE001
        print(sc["name"], "raised", repr(e))
