"""PowerShell entry point. Reuse Day 3's image, volume and two cached Delta jars."""
import argparse
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent
IMAGE = "apache/spark:3.5.7-scala2.12-java17-python3-ubuntu"
VOLUME = "activity-lab-spark-data"
JARS = ("/lab/ivy/jars/io.delta_delta-spark_2.12-3.3.2.jar",
        "/lab/ivy/jars/io.delta_delta-storage-3.3.2.jar")


def docker(*args):
    subprocess.run(["docker", *args], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["check", "demo", "once", "inspect", "restart"])
    mode = parser.parse_args().mode
    docker("volume", "inspect", VOLUME, "--format", "{{.Name}}")
    docker("image", "inspect", IMAGE, "--format", "{{.Id}}")
    access = "rw" if mode in ("once", "restart") else "ro"
    options = ["run", "--rm", "--init", "--network", "none", "--name", "activity-lab-silver",
               "-v", f"{VOLUME}:/lab:{access}", "-v", f"{HERE}:/app:ro",
               "-e", "SPARK_LOCAL_IP=127.0.0.1", "-e", "PYTHONUNBUFFERED=1"]
    if mode == "check":
        probe = ("import os,sys; from pathlib import Path; "
                 "missing=[p for p in sys.argv[1:] if not os.access(p,os.R_OK)]; "
                 "sys.exit('Missing or unreadable: '+str(missing)) if missing else "
                 "print('PASS Day 3 Bronze, Delta jars and Day 4 scripts found')")
        docker(*options, "--entrypoint", "python3", IMAGE, "-c", probe, *JARS,
               "/lab/delta/activity_bronze/_delta_log", "/lab/checkpoints",
               "/app/contract.py", "/app/silver.py")
        return
    docker(*options, "--entrypoint", "/opt/spark/bin/spark-submit", IMAGE,
           "--master", "local[2]", "--driver-memory", "1g",
           "--jars", ",".join(JARS), "--py-files", "/app/contract.py",
           "/app/silver.py", mode)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.returncode)
    except OSError as error:
        raise SystemExit(f"Could not run Docker: {error}")
