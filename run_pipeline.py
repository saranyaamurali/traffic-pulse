"""Start from the project root and keep ownership of the two Windows processes."""

import os
import subprocess
import sys
import time
from pathlib import Path


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True)


def spark_running():
    return bool(
        subprocess.check_output(
            ["docker", "compose", "ps", "--status", "running", "-q", "spark"]
        ).strip()
    )


def main():
    if Path(".env").is_file():
        for line in Path(".env").read_text(encoding="utf-8-sig").splitlines():
            if line.strip() and not line.lstrip().startswith("#"):
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip())
    topic = os.getenv("TRAFFIC_TOPIC", "traffic-topic")
    # A second launcher must not shut down the first one's services on exit.
    if spark_running():
        raise RuntimeError(
            "Spark is already running. Stop the existing pipeline first."
        )
    children = []
    try:
        compose("up", "-d", "--wait", "kafka")
        compose(
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "kafka:9092",
            "--create",
            "--if-not-exists",
            "--topic",
            topic,
            "--partitions",
            "1",
            "--replication-factor",
            "1",
        )
        compose("up", "-d", "spark")
        for module in ("dashboard.dashboard", "producer.traffic_dirty_producer"):
            children.append(subprocess.Popen([sys.executable, "-m", module]))
        while all(child.poll() is None for child in children):
            time.sleep(10)
            if not spark_running():
                raise RuntimeError("Spark exited. Check docker compose logs spark")
        raise RuntimeError("A local process exited. Check the output above.")
    except KeyboardInterrupt:
        print("Stopping Traffic Pulse")
    finally:
        for child in children:
            if child.poll() is None:
                child.terminate()
            child.wait()
        compose("stop", "spark", "kafka")


if __name__ == "__main__":
    main()
