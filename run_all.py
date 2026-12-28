import subprocess
import sys
import time

scripts = ["Bronze", "Silver", "gold", "incremental_load"]

start = time.time()
for s in scripts:
    print(f"\n===== Running {s} =====")
    t0 = time.time()
    result = subprocess.run([sys.executable, f"Notebooks/{s}.py"])
    if result.returncode != 0:
        print(f"FAILED at {s}. Stopping.")
        sys.exit(result.returncode)
    print(f"{s} finished in {time.time() - t0:.0f}s")

print(f"\nAll done in {time.time() - start:.0f}s")