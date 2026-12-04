"""Parse per-run JSONL logs and compute recovery / traffic / invariant metrics."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .util import RunConfig


def load_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line:
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return rows


def _first(events: list[dict], ev: str, **filters) -> dict | None:
    for e in events:
        if e.get("ev") == ev and all(e.get(k) == v for k, v in filters.items()):
            return e
    return None


def check_retx_never_acked(proxy_events: list[dict]) -> list[dict]:
    """Replay the proxy log causally and flag any retx of an already-acked seq."""
    acked: set[int] = set()
    bad: list[dict] = []
    for e in proxy_events:
        kind = e.get("ev")
        if kind == "ack":
            for seq in e.get("newly_acked", []):
                acked.add(int(seq))
        elif kind == "tx" and str(e.get("reason", "")).startswith("retx"):
            if int(e["seq"]) in acked:
                bad.append({"ts_ns": e["ts_ns"], "seq": e["seq"],
                            "reason": e["reason"], "path": e.get("path")})
        elif kind == "INVARIANT_VIOLATION":
            bad.append({"ts_ns": e["ts_ns"], "seq": e.get("seq"),
                        "reason": "engine-guard", "path": e.get("path")})
    return bad


def analyze_run(run_dir: str | Path) -> dict[str, Any]:
    run_dir = Path(run_dir)
    cfg = RunConfig.from_json(run_dir / "run_config.json")
    proxy = load_jsonl(run_dir / "proxy.jsonl")
    recv = load_jsonl(run_dir / "receiver.jsonl")
    emu = load_jsonl(run_dir / "emu.jsonl")
    meta: dict[str, Any] = {}
    meta_path = run_dir / "run_meta.json"
    if meta_path.exists():
        meta = json.loads(meta_path.read_text(encoding="utf-8"))

    cut = _first(emu, "cut", link="primary")
    replay = _first(emu, "replay", link="primary")
    t_cut = int(cut["ts_ns"]) if cut else None
    t_replay = int(replay["ts_ns"]) if replay else None

    deliveries = sorted(
        (e for e in recv if e.get("ev") == "deliver"),
        key=lambda e: int(e["ts_ns"]),
    )
    target = int(cfg.fault_at) + int(cfg.mss)  # end offset of trigger segment

    recovery_ms = None
    t_target = None
    for e in deliveries:
        if int(e.get("recv_next", 0)) >= target:
            t_target = int(e["ts_ns"])
            if t_cut is not None:
                recovery_ms = (t_target - t_cut) / 1e6
            break

    done = _first(recv, "receiver_done")
    done_ms_from_cut = None
    if done and t_cut is not None:
        done_ms_from_cut = (int(done["ts_ns"]) - t_cut) / 1e6

    # Largest inter-delivery gap whose midpoint falls in the fault neighbourhood
    # (ns units throughout; the big recovery gap may straddle t_cut with a few
    # drain deliveries just after cut, so a midpoint window is the robust test).
    max_gap_ms = None
    gap_at_cut_ms = None
    if len(deliveries) >= 2 and t_cut is not None:
        best = 0.0
        for a, b in zip(deliveries, deliveries[1:]):
            ta, tb = int(a["ts_ns"]), int(b["ts_ns"])
            mid = (ta + tb) // 2
            if t_cut - 100_000_000 <= mid <= t_cut + 3_000_000_000:
                best = max(best, (tb - ta) / 1e6)
        max_gap_ms = best
        for a, b in zip(deliveries, deliveries[1:]):
            if int(a["ts_ns"]) <= t_cut < int(b["ts_ns"]):
                gap_at_cut_ms = (int(b["ts_ns"]) - int(a["ts_ns"])) / 1e6
                break

    tx = [e for e in proxy if e.get("ev") == "tx"]

    def payload_sum(pred) -> int:
        return sum(int(e.get("len", 0)) for e in tx if pred(e))

    def wire_sum(path: str) -> int:
        return sum(int(e.get("wire_len", 0)) for e in tx if e.get("path") == path)

    new_bytes = payload_sum(lambda e: e.get("reason") == "new")
    replica_bytes = payload_sum(lambda e: e.get("reason") == "replica")
    retx_switch_bytes = payload_sum(lambda e: e.get("reason") == "retx-switch")
    retx_timeout_bytes = payload_sum(lambda e: e.get("reason") == "retx-timeout")
    retx_bytes = retx_switch_bytes + retx_timeout_bytes

    retx_seqs = sorted({int(e["seq"]) for e in tx
                         if str(e.get("reason", "")).startswith("retx")})
    replica_seqs = sorted({int(e["seq"]) for e in tx
                           if e.get("reason") == "replica"})

    switch = _first(proxy, "switch")
    switch_delay_ms = None
    switch_unacked = 0
    switch_unacked_seqs: list[int] = []
    if switch and t_cut is not None:
        switch_delay_ms = (int(switch["ts_ns"]) - t_cut) / 1e6
        switch_unacked = int(switch.get("unacked_count", 0))
        switch_unacked_seqs = [int(s) for s in switch.get("unacked_seqs", [])]

    dups = [e for e in recv if e.get("ev") == "dup"]
    dup_bytes_at_receiver = sum(int(e.get("len", 0)) for e in dups)
    dup_segments = len(dups)

    # End-to-end frame accounting over real sockets: every DATA frame the
    # proxy transmitted should be relayed by the emulator's forward queue and
    # logged as rx_data by the receiver.  A non-zero gap means the loopback UDP
    # stack dropped a datagram (harness/environment loss, not a protocol event)
    # and receiver-side duplicate bytes would be under-counted.
    tx_data_frames = len(tx)
    emu_fwd_data_relays = sum(
        1 for e in emu
        if e.get("ev") == "relay" and e.get("dir") == "fwd"
        and e.get("ftype") == 1
    )
    recv_rx_data_frames = sum(1 for e in recv if e.get("ev") == "rx_data")
    udp_frame_gap = emu_fwd_data_relays - recv_rx_data_frames
    frame_accounting_ok = (udp_frame_gap == 0
                           and tx_data_frames == emu_fwd_data_relays)

    # Ground-truth relay evidence on the primary path after the replay.
    primary_relay_after_replay = 0
    primary_relay_bytes_after_replay = 0
    if t_replay is not None:
        for e in emu:
            if (e.get("ev") == "relay" and e.get("link") == "primary"
                    and int(e["ts_ns"]) >= t_replay):
                primary_relay_after_replay += 1
                primary_relay_bytes_after_replay += int(e.get("len", 0))

    replay_info = replay.get("replayed", {}) if replay else {}
    held_cut = cut.get("hold_frames", {}) if cut else {}

    retx_violations = check_retx_never_acked(proxy)
    invariant_ok = (
        not retx_violations
        and switch_unacked <= int(cfg.window)
        and retx_switch_bytes <= int(cfg.window) * int(cfg.mss)
        and meta.get("integrity_ok") is True
    )

    e2e_ms = None
    if meta.get("sink_done_ns") and meta.get("source_start_ns"):
        e2e_ms = (int(meta["sink_done_ns"]) - int(meta["source_start_ns"])) / 1e6

    return {
        "run_dir": str(run_dir),
        "mode": cfg.mode,
        "rep": meta.get("rep"),
        "seed": cfg.seed,
        "size": cfg.size,
        "fault_at": cfg.fault_at,
        "outage_ms": cfg.outage_ms,
        "rto_ms": cfg.rto_ms,
        "mss": cfg.mss,
        "window": cfg.window,
        "t_cut_ns": t_cut,
        "t_replay_ns": t_replay,
        "recovery_target_ms": round(recovery_ms, 3) if recovery_ms is not None else None,
        "receiver_done_from_cut_ms": round(done_ms_from_cut, 3) if done_ms_from_cut is not None else None,
        "max_delivery_gap_ms": round(max_gap_ms, 3) if max_gap_ms is not None else None,
        "gap_span_cut_ms": round(gap_at_cut_ms, 3) if gap_at_cut_ms is not None else None,
        "switch_delay_after_cut_ms": round(switch_delay_ms, 3) if switch_delay_ms is not None else None,
        "switch_unacked_segments": switch_unacked,
        "switch_unacked_seqs": switch_unacked_seqs,
        "e2e_transfer_ms": round(e2e_ms, 3) if e2e_ms is not None else None,
        "tx_new_bytes": new_bytes,
        "tx_replica_payload_bytes": replica_bytes,
        "tx_retx_switch_payload_bytes": retx_switch_bytes,
        "tx_retx_timeout_payload_bytes": retx_timeout_bytes,
        "tx_retx_payload_bytes": retx_bytes,
        "tx_wire_primary_bytes": wire_sum("primary"),
        "tx_wire_backup_bytes": wire_sum("backup"),
        "retx_segment_count": len(retx_seqs),
        "replica_segment_count": len(replica_seqs),
        "receiver_dup_segments": dup_segments,
        "receiver_dup_payload_bytes": dup_bytes_at_receiver,
        "tx_data_frames": tx_data_frames,
        "emu_fwd_data_relays": emu_fwd_data_relays,
        "recv_rx_data_frames": recv_rx_data_frames,
        "udp_frame_gap": udp_frame_gap,
        "frame_accounting_ok": frame_accounting_ok,
        "emu_cut_hold_frames": held_cut,
        "emu_replay": replay_info,
        "primary_relay_after_replay_frames": primary_relay_after_replay,
        "primary_relay_after_replay_bytes": primary_relay_bytes_after_replay,
        "integrity_ok": bool(meta.get("integrity_ok")),
        "invariant_ok": bool(invariant_ok),
        "retx_violations": retx_violations,
        "sink_bytes": meta.get("sink_bytes"),
        "error": meta.get("error"),
    }
