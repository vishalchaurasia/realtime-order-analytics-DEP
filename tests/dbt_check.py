"""Compile separately from the active runner's target directory."""
from pathlib import Path
import os
import subprocess
os.environ["DBT_ENV_SECRET_PASSWORD"]=Path("/keys/db").read_text().strip()
for command in ("parse","compile"):
    subprocess.run(["dbt",command,"--target-path","/tmp/validation"],check=True,timeout=150)
