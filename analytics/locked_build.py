"""Hold a shared lease on the Compose raw mount throughout dbt's scan."""
import fcntl
import os
import subprocess

directory = os.open("../data/raw", os.O_RDONLY)
try:
    fcntl.flock(directory, fcntl.LOCK_SH)
    subprocess.run(["dbt", "build"], check=True)
finally:
    os.close(directory)
