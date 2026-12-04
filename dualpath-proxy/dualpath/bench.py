"""End-to-end benchmark orchestrator.

For every (mode, repeat) it:
  1. writes a RunConfig and spawns the real emulator / receiver / proxy
     processes (real loopback UDP + TCP sockets);
  2. runs a deterministic byte stream through proxy -> dual paths -> receiver;
  3. tails proxy.jsonl and injects the primary cut exactly when the segment at
     ``fault_at`` is transmitted, then replays the held old-path batch after
     ``outage_ms`` via the emulator control channel;
  4. verifies the reassembled sink bytes hash-equal the source payload;
  5. analyzes logs into metrics.json / results.csv;
  6. after the batch, builds summary.md + comparison.svg via dualpath.report.

Usage:
    python -m dualpath.bench --repeats 6
    python -m dualpath.bench --quick
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

from .metrics import analyze_run
from .report import build_report
from .util import RunConfig, now_ns

PROJECT_ROOT = Path(__file__).resolve().parent.parent
PKG_MODULE = "dualpath"

COMPONENTS = ("emulator", "receiver", "proxy")


def control_cmd(port: int, obj: dict, timeout: float = 5.0) -> dict:
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall(json.dumps(obj).encode("utf-8") + b"\n")
        fh = sock.makefile("r", encoding="utf-8")
        line = fh.readline()
    if not line:
        raise RuntimeError(f"empty control reply for {obj}")
    return json.loads(line)


def wait_log_event(path: Path, ev: str, timeout: float = 15.0) -> dict | None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if rec.get("ev") == ev:
                    return rec
        time.sleep(0.05)
    return None


def wait_tcp_port(port: int, timeout: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.1)
    return False


def cleanup_stray() -> None:
    """Kill processes from a previous crashed batch."""
    try:
        subprocess.run(
            ["pkill", "-f", r"dualpath\.(emulator|proxy|receiver)"],
            check=False, capture_output=True, timeout=10,
        )
        time.sleep(0.4)
    except FileNotFoundError:
        pass


def _start_component(name: str, run_dir: Path, config_path: Path) -> subprocess.Popen:
    # Metrics/readiness code expects emu.jsonl for the emulator.
    log_stem = {"emulator": "emu"}.get(name, name)
    log_path = run_dir / f"{log_stem}.jsonl"
    out_path = run_dir / f"{name}.out"
    out_fh = out_path.open("wb")
    cmd = [sys.executable, "-m", f"{PKG_MODULE}.{name}",
           "--config", str(config_path), "--log", str(log_path)]
    proc = subprocess.Popen(
        cmd, cwd=str(PROJECT_ROOT), stdout=out_fh, stderr=subprocess.STDOUT,
        env={**__import__("os").environ, "PYTHONUNBUFFERED": "1"},
    )
    proc._out_fh = out_fh  # type: ignore[attr-defined]
    return proc


def _stop_processes(procs: list[subprocess.Popen]) -> None:
    for p in procs:
        if p.poll() is None:
            p.terminate()
    deadline = time.monotonic() + 5
    for p in procs:
        remaining = max(0.0, deadline - time.monotonic())
        try:
            p.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=3)
    for p in procs:
        fh = getattr(p, "_out_fh", None)
        if fh is not None:
            try:
                fh.close()
            except Exception:
                pass


def run_sink(cfg: RunConfig, run_dir: Path, payload_size: int,
             result: dict, done: threading.Event) -> None:
    try:
        sock = None
        last_err = None
        for _ in range(100):
            try:
                sock = socket.create_connection(("127.0.0.1", cfg.recv_tcp), timeout=2)
                break
            except OSError as exc:
                last_err = exc
                time.sleep(0.05)
        if sock is None:
            result["error"] = f"sink connect failed: {last_err}"
            done.set()
            return
        result["connected_ns"] = now_ns()
        received = bytearray()
        with (run_dir / "output.bin").open("wb") as out:
            while len(received) < payload_size:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                out.write(chunk)
                received.extend(chunk)
        sock.close()
        result["sink_bytes"] = len(received)
        result["sink_done_ns"] = now_ns()
        result["sink_sha256"] = hashlib.sha256(bytes(received)).hexdigest()
    except Exception as exc:  # pragma: no cover - harness diagnostic
        result["error"] = f"sink thread: {exc!r}"
    finally:
        done.set()


def run_source(cfg: RunConfig, payload: bytes, result: dict) -> None:
    try:
        sock = None
        last_err = None
        for _ in range(100):
            try:
                sock = socket.create_connection(("127.0.0.1", cfg.proxy_tcp), timeout=2)
                break
            except OSError as exc:
                last_err = exc
                time.sleep(0.05)
        if sock is None:
            result["error"] = f"source connect failed: {last_err}"
            return
        result["source_start_ns"] = now_ns()
        with sock:
            sock.sendall(payload)
            sock.shutdown(socket.SHUT_WR)
        result["source_done_ns"] = now_ns()
    except Exception as exc:  # pragma: no cover
        result["error"] = f"source thread: {exc!r}"


def run_one(mode: str, rep: int, args, batch_dir: Path) -> dict:
    run_dir = batch_dir / f"{mode}_r{rep:02d}"
    run_dir.mkdir(parents=True, exist_ok=True)

    cfg = RunConfig.default()
    cfg.mode = mode
    cfg.size = args.size
    cfg.fault_at = args.fault_at
    cfg.outage_ms = args.outage_ms
    cfg.rto_ms = args.rto_ms
    cfg.mss = args.mss
    cfg.window = args.window
    cfg.seed = args.seed + rep * 7919 + (0 if mode == "timeout" else 100000)
    config_path = run_dir / "run_config.json"
    cfg.to_json(config_path)

    payload = random.Random(cfg.seed).randbytes(cfg.size)
    (run_dir / "input.bin").write_bytes(payload)
    input_sha = hashlib.sha256(payload).hexdigest()

    procs: list[subprocess.Popen] = []
    replay_timer: threading.Timer | None = None
    trigger_info: dict = {}
    sink_result: dict = {}
    sink_done = threading.Event()

    try:
        emu_proc = _start_component("emulator", run_dir, config_path)
        recv_proc = _start_component("receiver", run_dir, config_path)
        proxy_proc = _start_component("proxy", run_dir, config_path)
        procs = [emu_proc, recv_proc, proxy_proc]

        if wait_log_event(run_dir / "emu.jsonl", "emu_ready", 15) is None:
            raise RuntimeError("emulator did not become ready")
        if wait_log_event(run_dir / "proxy.jsonl", "proxy_ready", 15) is None:
            raise RuntimeError("proxy did not become ready")
        if wait_log_event(run_dir / "receiver.jsonl", "receiver_ready", 15) is None:
            raise RuntimeError("receiver did not become ready")
        if not wait_tcp_port(cfg.ctrl_tcp, 5):
            raise RuntimeError("emulator control port unavailable")

        sink_thread = threading.Thread(
            target=run_sink, args=(cfg, run_dir, cfg.size, sink_result, sink_done),
            daemon=True, name="sink",
        )
        sink_thread.start()
        # Wait until the real sink is attached to the receiver.
        if wait_log_event(run_dir / "receiver.jsonl", "sink_connected", 10) is None:
            raise RuntimeError("sink never connected")

        triggered = threading.Event()

        def tail_trigger() -> None:
            proxy_log = run_dir / "proxy.jsonl"
            deadline = time.monotonic() + 30
            fh = None
            while time.monotonic() < deadline and not triggered.is_set():
                if fh is None:
                    if proxy_log.exists():
                        fh = proxy_log.open("r", encoding="utf-8")
                    else:
                        time.sleep(0.02)
                        continue
                line = fh.readline()
                if not line:
                    time.sleep(0.004)
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if (rec.get("ev") == "tx" and rec.get("reason") == "new"
                        and int(rec.get("seq", -1)) >= cfg.fault_at):
                    triggered.set()
                    trigger_info["trigger_seq"] = rec["seq"]
                    trigger_info["trigger_ts_bench_ns"] = now_ns()
                    try:
                        cut_reply = control_cmd(
                            cfg.ctrl_tcp, {"cmd": "cut", "link": "primary"})
                        trigger_info["cut_reply"] = cut_reply
                        delay_s = cfg.outage_ms / 1000.0

                        def do_replay() -> None:
                            try:
                                rep_reply = control_cmd(
                                    cfg.ctrl_tcp,
                                    {"cmd": "replay", "link": "primary"},
                                    timeout=10,
                                )
                                trigger_info["replay_reply"] = rep_reply
                            except Exception as exc:
                                trigger_info["replay_error"] = repr(exc)

                        nonlocal replay_timer
                        replay_timer = threading.Timer(delay_s, do_replay)
                        replay_timer.daemon = True
                        replay_timer.start()
                    except Exception as exc:
                        trigger_info["cut_error"] = repr(exc)
                    return

        tail_thread = threading.Thread(target=tail_trigger, daemon=True, name="tail")
        tail_thread.start()

        source_result: dict = {}
        source_thread = threading.Thread(
            target=run_source, args=(cfg, payload, source_result),
            daemon=True, name="source",
        )
        source_thread.start()

        if not sink_done.wait(timeout=45):
            sink_result["error"] = "sink did not complete within 45s"
        source_thread.join(timeout=5)
        tail_thread.join(timeout=2)

        time.sleep(0.6)  # let final log lines hit disk
    finally:
        if replay_timer is not None:
            replay_timer.cancel()
        _stop_processes(procs)
        time.sleep(0.25)

    output_sha = sink_result.get("sink_sha256")
    integrity_ok = (
        not sink_result.get("error")
        and sink_result.get("sink_bytes") == cfg.size
        and output_sha == input_sha
    )
    meta = {
        "mode": mode,
        "rep": rep,
        "input_sha256": input_sha,
        "output_sha256": output_sha,
        "integrity_ok": integrity_ok,
        "sink_bytes": sink_result.get("sink_bytes"),
        "sink_done_ns": sink_result.get("sink_done_ns"),
        "source_start_ns": source_result.get("source_start_ns"),
        "source_done_ns": source_result.get("source_done_ns"),
        "sink_connected_ns": sink_result.get("connected_ns"),
        "trigger": trigger_info,
        "error": sink_result.get("error") or trigger_info.get("cut_error"),
    }
    (run_dir / "run_meta.json").write_text(
        json.dumps(meta, indent=2, sort_keys=True), encoding="utf-8"
    )

    metrics = analyze_run(run_dir)
    metrics["input_sha256"] = input_sha
    (run_dir / "metrics.json").write_text(
        json.dumps(metrics, indent=2, sort_keys=True), encoding="utf-8"
    )
    return metrics


CSV_COLUMNS = [
    "batch", "mode", "rep", "integrity_ok", "invariant_ok",
    "recovery_target_ms", "switch_delay_after_cut_ms",
    "receiver_done_from_cut_ms", "max_delivery_gap_ms", "gap_span_cut_ms",
    "e2e_transfer_ms",
    "tx_new_bytes", "tx_replica_payload_bytes",
    "tx_retx_switch_payload_bytes", "tx_retx_timeout_payload_bytes",
    "tx_retx_payload_bytes",
    "tx_wire_primary_bytes", "tx_wire_backup_bytes",
    "retx_segment_count", "replica_segment_count",
    "switch_unacked_segments",
    "receiver_dup_segments", "receiver_dup_payload_bytes",
    "tx_data_frames", "emu_fwd_data_relays", "recv_rx_data_frames",
    "udp_frame_gap", "frame_accounting_ok",
    "primary_relay_after_replay_frames", "primary_relay_after_replay_bytes",
    "outage_ms", "rto_ms", "window", "mss", "size", "fault_at",
]


def append_csv(batch_dir: Path, metrics: dict) -> None:
    csv_path = batch_dir / "results.csv"
    exists = csv_path.exists()
    import csv
    with csv_path.open("a", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        if not exists:
            writer.writeheader()
        row = {"batch": batch_dir.name}
        row.update(metrics)
        writer.writerow(row)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Dual-path proxy comparison benchmark")
    ap.add_argument("--repeats", type=int, default=6)
    ap.add_argument("--modes", default="timeout,replica")
    ap.add_argument("--size", type=int, default=262_144)
    ap.add_argument("--fault-at", type=int, default=65_536)
    ap.add_argument("--outage-ms", type=float, default=450.0)
    ap.add_argument("--rto-ms", type=float, default=120.0)
    ap.add_argument("--mss", type=int, default=1024)
    ap.add_argument("--window", type=int, default=12)
    ap.add_argument("--seed", type=int, default=20261205)
    ap.add_argument("--out-root", default=str(PROJECT_ROOT / "experiments" / "results"))
    ap.add_argument("--quick", action="store_true",
                    help="small fast smoke run (1 repeat, 32 KiB)")
    ap.add_argument("--no-report", action="store_true")
    args = ap.parse_args(argv)

    if args.quick:
        args.repeats = 1
        args.size = 32_768
        args.fault_at = 8_192
        args.outage_ms = 250.0
        args.rto_ms = 80.0

    modes = [m.strip() for m in args.modes.split(",") if m.strip()]
    out_root = Path(args.out_root)
    out_root.mkdir(parents=True, exist_ok=True)
    batch_dir = out_root / f"batch_{time.strftime('%Y%m%d_%H%M%S')}"
    batch_dir.mkdir(parents=True)
    latest = out_root / "latest"
    if latest.is_symlink() or latest.exists():
        try:
            if latest.is_symlink() or latest.is_file():
                latest.unlink()
            else:
                latest.rmdir()
        except OSError:
            pass
    latest.symlink_to(batch_dir.name, target_is_directory=True)

    cleanup_stray()
    print(f"[bench] batch dir: {batch_dir}")
    print(f"[bench] modes={modes} repeats={args.repeats} size={args.size} "
          f"fault_at={args.fault_at} outage={args.outage_ms}ms rto={args.rto_ms}ms")

    all_metrics: list[dict] = []
    for mode in modes:
        for rep in range(1, args.repeats + 1):
            t0 = time.monotonic()
            try:
                m = run_one(mode, rep, args, batch_dir)
            except Exception as exc:
                print(f"[bench] {mode} r{rep:02d} HARNESS ERROR: {exc!r}")
                m = {"mode": mode, "rep": rep, "integrity_ok": False,
                     "invariant_ok": False, "error": f"harness: {exc!r}"}
                (batch_dir / f"{mode}_r{rep:02d}").mkdir(exist_ok=True)
                (batch_dir / f"{mode}_r{rep:02d}" / "metrics.json").write_text(
                    json.dumps(m, indent=2), encoding="utf-8")
            all_metrics.append(m)
            append_csv(batch_dir, m)
            dt = time.monotonic() - t0
            rec = m.get("recovery_target_ms")
            dup = m.get("receiver_dup_payload_bytes")
            ok = m.get("integrity_ok") and m.get("invariant_ok")
            print(f"[bench] {mode:8s} r{rep:02d} {dt:5.1f}s "
                  f"integrity={m.get('integrity_ok')} invariant={m.get('invariant_ok')} "
                  f"recovery={rec}ms dup_rx={dup}B retx={m.get('tx_retx_payload_bytes')}B "
                  f"switch_delay={m.get('switch_delay_after_cut_ms')}ms "
                  f"frame_gap={m.get('udp_frame_gap')}"
                  + (f" ERROR={m.get('error')}" if m.get('error') else ""))

    if not args.no_report:
        report_path = build_report(batch_dir)
        print(f"[bench] report: {report_path}")
        svg = batch_dir / "comparison.svg"
        if svg.exists():
            print(f"[bench] chart:  {svg}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
