"""Run benchmark or injected crash in a fresh isolated Compose project."""
import argparse
import json
import os
import re
import subprocess
import time
import uuid
from pathlib import Path


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["benchmark", "crash"], default="benchmark")
    p.add_argument("--output", default=None)
    args = p.parse_args()
    # Never touch a user's existing database; choose a fresh isolated project.
    project = "iot-" + args.mode + "-" + uuid.uuid4().hex[:8]
    root = Path(__file__).resolve().parents[1]
    env = dict(os.environ, REPLAY_SPEED="0", REPLAY_SEED="42", LATE_RATE="0.05", MALFORMED_RATE="0.01")

    def compose(*command, check=True):
        proc = subprocess.run(
            ["docker", "compose", "-p", project, *command],
            cwd=root, env=env, capture_output=True, text=True, encoding="utf-8", errors="replace",
        )
        print(proc.stdout, end="", flush=True)
        if proc.stderr:
            print(proc.stderr, end="", flush=True)
        if check and proc.returncode:
            raise RuntimeError(f"Compose command failed: {command}, exit code={proc.returncode}")
        return proc

    def verify():
        output = compose("run", "--rm", "--no-deps", "verifier").stdout
        start = output.find('{\n  "expected_events"')
        if start < 0:
            raise RuntimeError("Verification did not produce a report")
        return json.JSONDecoder().raw_decode(output[start:])[0]

    def wait_for_catchup():
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            result = compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-consumer-groups.sh",
                             "--bootstrap-server", "kafka:9092", "--describe",
                             "--group", "iot-consumer", check=False)
            rows = [line.split() for line in result.stdout.splitlines()
                    if re.match(r"^\s*iot-consumer\s+sensor-events\s+", line)]
            if len(rows) == 3 and all(r[5] == "0" or (r[4] == "0" and r[5] == "-") for r in rows):
                return
            time.sleep(2)
        raise RuntimeError("Consumer did not catch up")

    try:
        compose("up", "-d", "--wait", "kafka", "postgres")
        compose("build", "producer", "consumer", "verifier")
        if args.mode == "crash":
            compose("run", "--rm", "--no-deps", "producer")
            crash = compose("run", "--rm", "--no-deps", "-e", "CRASH_AFTER_DB_WRITE=1", "consumer", check=False)
            if crash.returncode != 99:
                raise RuntimeError(f"Expected crash exit 99; got {crash.returncode}")
            compose("up", "-d", "--no-deps", "consumer")
        else:
            # Unthrottled producer plus live consumer; startup excluded by verifier's ledger times.
            compose("up", "-d", "--no-deps", "consumer")
            compose("run", "--rm", "--no-deps", "producer")
        wait_for_catchup()
        report = verify()
        if args.mode == "crash":
            compose("run", "--rm", "--no-deps", "producer")
            wait_for_catchup()
            again = verify()
            for key in ("accepted", "late", "dead_letters", "windows", "database_events"):
                if report[key] != again[key]:
                    raise RuntimeError(f"Replay changed {key}")
            report["crash_exit_code"] = 99
            report["duplicate_replay_unchanged"] = True
        report["mode"] = args.mode
        report["replay_speed"] = 0
        output = Path(args.output) if args.output else root / "docs" / f"{args.mode}-result.json"
        output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(f"Result saved: {output}")
    finally:
        # Only this randomly named demo's volumes are removed.
        compose("down", "-v", "--remove-orphans", check=False)


if __name__ == "__main__":
    main()
