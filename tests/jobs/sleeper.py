"""Non-resumable test job: sleeps args.sleep seconds and exits with args.rc."""
import json
import os
import sys
import time

a = json.loads(os.environ.get("PGYIELD_ARGS") or "{}")
time.sleep(float(a.get("sleep", 0.5)))
print("slept")
sys.exit(int(a.get("rc", 0)))
