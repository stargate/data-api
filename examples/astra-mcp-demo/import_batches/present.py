"""Launch the import-batch presentation against the prepared local Docker stack."""

import argparse
from contextlib import ExitStack
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import webbrowser


HERE = Path(__file__).resolve().parent
STAGE_URL = "http://127.0.0.1:18184/?pace=live"


def stop(process):
    """Stop this launcher’s process group, including any active Codex turn."""
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()


def start(stack, command, *, log=None):
    output = stack.enter_context(log.open("x", buffering=1)) if log else None
    process = subprocess.Popen(
        command, stdout=output, stderr=subprocess.STDOUT if log else None, start_new_session=True
    )
    stack.callback(stop, process)
    return process


def ready(process, log, marker):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"{log.stem} exited with code {process.returncode}. See {log}.")
        if marker in log.read_text():
            return
        time.sleep(0.1)
    raise RuntimeError(f"{log.stem} did not report {marker} within one minute. See {log}.")


def present(directory, recording, automatic):
    if not automatic and not sys.stdin.isatty():
        raise ValueError(
            "For speaker prompts, run from a terminal. For unattended capture, add --auto."
        )
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.iterdir()):
        raise ValueError(
            f"Choose a new or empty take directory. {directory} already contains files."
        )
    events = directory / "events.jsonl"
    python = [sys.executable, "-B", "-u"]
    recorder = ["node", str(HERE / "stage.mjs"), "--events", str(events)]
    if recording:
        if recording.suffix.lower() != ".mp4" or not recording.parent.is_dir():
            raise ValueError("--record requires a new .mp4 path in an existing directory.")
        partial = recording.with_name(recording.stem + ".partial.mp4")
        if recording.exists() or partial.exists():
            raise ValueError(f"Choose a new video name. {recording} or {partial} already exists.")
        recorder.extend(["--record", str(partial)])
    with ExitStack() as children:
        proxy_log = directory / "proxy.log"
        proxy = start(
            children,
            [*python, str(HERE / "trace_proxy.py"), "--events", str(events)],
            log=proxy_log,
        )
        ready(proxy, proxy_log, "Listening on 127.0.0.1:")
        stage_log = directory / "stage.log"
        stage = start(children, recorder, log=stage_log)
        ready(stage, stage_log, "CAPTURE READY" if recording else "LIVE STAGE")
        print(f"Live presentation: {STAGE_URL}", flush=True)
        if not automatic:
            webbrowser.open(STAGE_URL)
            input("Present the opening slide. Press Return here to start the builder. ")
        command = [*python, str(HERE / "run.py"), "live", str(directory)]
        if not automatic:
            command.append("--present")
        runner = start(children, command)
        while runner.poll() is None:
            if proxy.poll() is not None or stage.poll() is not None:
                raise RuntimeError(
                    f"A presentation service exited during the run. See {directory}."
                )
            time.sleep(0.2)
        if runner.returncode:
            raise RuntimeError(
                f"The live run exited with code {runner.returncode}. Trace retained in {directory}."
            )
        if recording:
            print("Recording the remaining exchanges and final receipt.", flush=True)
            if stage.wait() != 0 or "CAPTURE COMPLETE" not in stage_log.read_text():
                raise RuntimeError(f"The recording did not finish. See {stage_log}.")
            # Publish only finalized footage, and never replace a file another take created.
            os.link(partial, recording)
            partial.unlink()
            print(f"Saved {recording}", flush=True)
        if not automatic:
            input("Leave the receipt and report up for discussion. Press Return here to finish. ")
        elif not recording:
            time.sleep(15)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "directory",
        type=Path,
        help="New or empty directory for this take's events, inputs, and logs",
    )
    parser.add_argument(
        "--record", type=Path, metavar="NEW.mp4", help="Capture a silent, captioned 1080p MP4"
    )
    parser.add_argument(
        "--auto",
        action="store_true",
        help="Run both sessions without speaker prompts or opening a browser window",
    )
    args = parser.parse_args()
    try:
        present(
            args.directory.expanduser().resolve(),
            args.record.expanduser().resolve() if args.record else None,
            args.auto,
        )
    except KeyboardInterrupt:
        print("Presentation interrupted. The take directory has been preserved.", file=sys.stderr)
        return 130
    except (EOFError, OSError, ValueError, RuntimeError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":

    def interrupted(signum, frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    sys.exit(main())
