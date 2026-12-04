"""Aggregate a benchmark batch into aggregate.json, summary.md and comparison.svg.

The SVG is hand-rolled stdlib output following the dataviz guidance: two
independent panels (different units -> never a dual axis), validated
categorical colors (blue=timeout, orange=replica), direct value labels plus
a legend (identity never color-alone), mean +/- std error bars, recessive
grid, native <title> hover tooltips, and the full numbers live in summary.md
(the table view).
"""

from __future__ import annotations

import json
import math
import statistics
from pathlib import Path
from typing import Any

BLUE = "#2a78d6"
ORANGE = "#eb6834"
INK = "#0b0b0b"
INK2 = "#52514e"
MUTED = "#898781"
GRID = "#e1e0d9"
BASE = "#c3c2b7"
SURFACE = "#fcfcfb"

MODE_LABEL = {"timeout": "timeout switch", "replica": "short-window replica"}
MODE_COLOR = {"timeout": BLUE, "replica": ORANGE}
MODE_ORDER = ["timeout", "replica"]


def collect_runs(batch_dir: Path) -> list[dict[str, Any]]:
    runs = []
    for mj in sorted(batch_dir.glob("*_r*/metrics.json")):
        try:
            runs.append(json.loads(mj.read_text(encoding="utf-8")))
        except json.JSONDecodeError:
            continue
    return runs


def agg(values: list[float | int | None]) -> dict[str, float | None]:
    vals = [float(v) for v in values if v is not None]
    if not vals:
        return {"mean": None, "std": None, "min": None, "max": None, "n": 0}
    mean = statistics.fmean(vals)
    std = statistics.stdev(vals) if len(vals) > 1 else 0.0
    return {"mean": mean, "std": std, "min": min(vals), "max": max(vals),
            "n": len(vals)}


def aggregate(runs: list[dict]) -> dict[str, Any]:
    by_mode: dict[str, list[dict]] = {}
    for r in runs:
        by_mode.setdefault(r.get("mode", "?"), []).append(r)
    out: dict[str, Any] = {"modes": {}}
    metric_keys = [
        "recovery_target_ms", "switch_delay_after_cut_ms",
        "receiver_done_from_cut_ms", "max_delivery_gap_ms",
        "gap_span_cut_ms", "e2e_transfer_ms",
        "tx_replica_payload_bytes", "tx_retx_payload_bytes",
        "tx_retx_switch_payload_bytes", "receiver_dup_payload_bytes",
        "receiver_dup_segments", "tx_wire_primary_bytes",
        "tx_wire_backup_bytes", "retx_segment_count",
        "switch_unacked_segments",
    ]
    for mode, rs in by_mode.items():
        entry: dict[str, Any] = {"runs": len(rs)}
        for k in metric_keys:
            entry[k] = agg([r.get(k) for r in rs])
        entry["integrity_pass"] = sum(1 for r in rs if r.get("integrity_ok"))
        entry["invariant_pass"] = sum(1 for r in rs if r.get("invariant_ok"))
        # Old batches predate the accounting fields; treat missing as n/a.
        entry["frame_accounting_pass"] = sum(
            1 for r in rs if r.get("frame_accounting_ok", True)
        )
        entry["frame_accounting_checked"] = sum(
            1 for r in rs if "frame_accounting_ok" in r
        )
        out["modes"][mode] = entry
    if runs:
        out["scenario"] = {
            "size": runs[0].get("size"), "fault_at": runs[0].get("fault_at"),
            "outage_ms": runs[0].get("outage_ms"), "rto_ms": runs[0].get("rto_ms"),
            "mss": runs[0].get("mss"), "window": runs[0].get("window"),
        }
    return out


def kib(n: float | None) -> str:
    if n is None:
        return "—"
    return f"{n / 1024:.1f} KiB"


def ms(v: float | None, digits: int = 1) -> str:
    if v is None:
        return "—"
    return f"{v:.{digits}f} ms"


def build_markdown(batch_dir: Path, runs: list[dict], summary: dict) -> Path:
    s = summary.get("scenario", {}) or {}
    fault_at = s.get("fault_at") or 0
    mss = s.get("mss") or 1024
    lines: list[str] = []
    lines.append("# 本地双路径数据代理 —— 策略对比实验报告")
    lines.append("")
    lines.append(f"- 批次目录: `{batch_dir.name}`")
    lines.append(f"- 场景: 流大小 {s.get('size', '?')} B，断连注入点 seq≥{fault_at} "
                 f"（目标点 {fault_at + mss}），"
                 f"主路径中断 {s.get('outage_ms', '?')} ms 后回放扣留帧")
    lines.append(f"- 参数: MSS={s.get('mss', '?')} B，发送窗口={s.get('window', '?')} 段，"
                 f"timeout 模式 RTO={s.get('rto_ms', '?')} ms；"
                 f"主路径单向时延 8±2 ms，备路径 30±5 ms（真实 UDP 回环 + 仿真器）")
    lines.append("")
    lines.append("## 1. 汇总结果（每策略 "
                 f"{summary['modes'].get('timeout', {}).get('runs', 0)} 次重复，mean ± std）")
    lines.append("")
    lines.append("| 指标 | timeout（等超时切换） | replica（短窗口主动复制） |")
    lines.append("|---|---:|---:|")

    def cell(mode: str, key: str, fmt) -> str:
        e = summary["modes"].get(mode, {}).get(key)
        if not e or e["mean"] is None:
            return "—"
        return f"{fmt(e['mean'])} ± {fmt(e['std'])}"

    rows = [
        ("**恢复时间**：cut→接收端越过故障目标点", "recovery_target_ms", ms),
        ("切换决策延迟（相对 cut）", "switch_delay_after_cut_ms", ms),
        ("接收端最大投递间隔", "max_delivery_gap_ms", ms),
        ("端到端传输耗时", "e2e_transfer_ms", ms),
        ("接收端实际收到的重复载荷", "receiver_dup_payload_bytes", kib),
        ("主动复制载荷（replica 模式）", "tx_replica_payload_bytes", kib),
        ("重传载荷（仅未确认段）", "tx_retx_payload_bytes", kib),
        ("主路径线字节（含帧头）", "tx_wire_primary_bytes", kib),
        ("备路径线字节（含帧头）", "tx_wire_backup_bytes", kib),
        ("切换时重传段数", "switch_unacked_segments", lambda v: f"{v:.1f}"),
    ]
    for label, key, fmt in rows:
        lines.append(f"| {label} | {cell('timeout', key, fmt)} | {cell('replica', key, fmt)} |")
    lines.append("")
    lines.append("完整性校验：" + "；".join(
        f"{m}: {summary['modes'][m]['integrity_pass']}/{summary['modes'][m]['runs']} "
        f"字节哈希一致，不变量 {summary['modes'][m]['invariant_pass']}/{summary['modes'][m]['runs']}"
        for m in MODE_ORDER if m in summary["modes"]))
    frame_parts = []
    for m in MODE_ORDER:
        e = summary["modes"].get(m)
        if e and e.get("frame_accounting_checked"):
            frame_parts.append(
                f"{m}: 帧账目一致 {e['frame_accounting_pass']}/{e['frame_accounting_checked']} "
                f"（代理 tx DATA == 仿真器前向 relay == 接收端 rx_data）")
    if frame_parts:
        lines.append("")
        lines.append("帧账目（真实 socket 计数交叉核对）：" + "；".join(frame_parts))
    lines.append("")
    lines.append("## 2. 每次运行明细")
    lines.append("")
    lines.append("| 模式 | 重复 | 完整性 | 不变量 | 恢复 ms | 切换延迟 ms | 重复载荷 B | "
                 "重传载荷 B | 复制载荷 B | 端到端 ms |")
    lines.append("|---|---:|:---:|:---:|---:|---:|---:|---:|---:|---:|")
    for r in sorted(runs, key=lambda r: (MODE_ORDER.index(r["mode"]) if r.get("mode") in MODE_ORDER else 9,
                                        r.get("rep", 0))):
        lines.append(
            f"| {MODE_LABEL.get(r.get('mode'), r.get('mode'))} | {r.get('rep')} "
            f"| {'✅' if r.get('integrity_ok') else '❌'} "
            f"| {'✅' if r.get('invariant_ok') else '❌'} "
            f"| {ms(r.get('recovery_target_ms'))} "
            f"| {ms(r.get('switch_delay_after_cut_ms'))} "
            f"| {r.get('receiver_dup_payload_bytes')} "
            f"| {r.get('tx_retx_payload_bytes')} "
            f"| {r.get('tx_replica_payload_bytes')} "
            f"| {ms(r.get('e2e_transfer_ms'))} |"
        )
    lines.append("")
    lines.append("## 3. 正确性与关键不变量")
    lines.append("")
    lines.append("1. **有序复原**：接收端按共享字节序号重组；乱序段进入重排缓存，"
                 "重复/迟到副本（含 cut 后回放的旧主路径数据、备路径复制副本）"
                 "按 `seq < recv_next` 或已在缓存中判定为重复并丢弃，输出字节与输入 SHA-256 一致。")
    lines.append("2. **迟到 ACK 安全**：ACK 携带累计 `ack=recv_next` 与 SACK 块；"
                 "发送端状态只单调前进，迟到/旧 ACK 不会回退窗口；SACK 精确标记已收段。")
    lines.append("3. **只重传未确认内容**：切换事件日志中的 `unacked_seqs` 数量 ≤ 发送窗口；"
                 "日志因果回放校验 `check_retx_never_acked` 对所有重传帧确认其序号当时未被 ACK；"
                 "切换重传字节 ≤ `window × MSS`，**不存在因切换重发整个流**"
                 f"（流大小 {s.get('size')} B）。")
    lines.append("4. **断连回放真实发生**：仿真器 `cut` 时把延迟堆中未投递帧与中断期间到达帧"
                 "全部扣留，`replay` 时按原顺序经延迟管线重新注入；每轮 `emu.jsonl` 记录 "
                 "`cut/replay/relay` 事件，可核对旧路径数据与 ACK 在切换后才到达。")
    lines.append("5. **真实 socket 帧账目闭环**：所有 UDP 端点设置 4 MiB 收发缓冲，回放批次按"
                 " 1 ms/帧 节奏注入以避免人为微突发；`metrics` 交叉核对代理 `tx` DATA 帧数、"
                 "仿真器前向 `relay` 帧数与接收端 `rx_data` 帧数，三者必须相等"
                 "（`udp_frame_gap=0`），确保重复流量统计没有被内核缓冲丢帧污染。")
    lines.append("")
    lines.append("## 4. 复现方式")
    lines.append("")
    lines.append("```bash")
    lines.append("cd dualpath-proxy")
    lines.append("# 完整对比（2 策略 × 6 重复）")
    lines.append("python -m dualpath.bench --repeats 6")
    lines.append("# 快速冒烟（1 次、32 KiB）")
    lines.append("python -m dualpath.bench --quick")
    lines.append("# 仅跑单元/集成测试（纯内存假链路，含 cut/replay 时序）")
    lines.append("python -m unittest discover -s tests -v")
    lines.append("```")
    lines.append("")
    lines.append("产物：每轮目录含 `run_config.json`、`run_meta.json`、`metrics.json`、"
                 "`input.bin`、`output.bin` 及 `proxy/receiver/emu.jsonl` 全事件日志；"
                 "批次目录含 `results.csv`、`aggregate.json`、`comparison.svg`。")
    lines.append("")
    lines.append("## 5. 结论解读")
    lines.append("")
    t = summary["modes"]
    if "timeout" in t and "replica" in t:
        rt = t["timeout"]["recovery_target_ms"]["mean"]
        rr = t["replica"]["recovery_target_ms"]["mean"]
        dt = t["timeout"]["receiver_dup_payload_bytes"]["mean"]
        dr = t["replica"]["receiver_dup_payload_bytes"]["mean"]
        if rt and rr:
            lines.append(f"- **恢复时间**：timeout 平均 {ms(rt)}，replica 平均 {ms(rr)}；"
                         f"主动复制把故障恢复缩短约 {rt / rr:.1f}×"
                         f"（复制副本在 cut 时已在备路径在途，恢复只受备路径时延约束；"
                         f"timeout 需先等 RTO 再走备路径重传未确认窗口）。")
        if dt is not None and dr is not None:
            lines.append(f"- **重复流量**：接收端实测重复载荷 timeout 平均 {kib(dt)}，"
                         f"replica 平均 {kib(dr)}；复制策略以约 "
                         f"{(dr / dt if dt else float('inf')):.0f}× 的重复接收流量换取更快恢复"
                         "（每个段在短窗口内双发；timeout 仅重传未确认窗口，"
                         "外加回放旧路径副本造成的少量重复）。")
    lines.append("")
    report_path = batch_dir / "summary.md"
    report_path.write_text("\n".join(lines), encoding="utf-8")
    return report_path


def _svg_panel(x0: int, y0: int, w: int, h: int, title: str, unit: str,
               items: list[dict], key: str, fmt, err_key: str | None = None) -> str:
    """Render one bar panel with its own y scale. items: [{label, mean, std, color, tip}]."""
    pad_l, pad_r, pad_t, pad_b = 56, 16, 34, 46
    pw, ph = w - pad_l - pad_r, h - pad_t - pad_b
    means = [it["mean"] or 0 for it in items]
    stds = [it.get("std") or 0 for it in items]
    ymax = max((m + s for m, s in zip(means, stds)), default=1) * 1.25
    if ymax <= 0:
        ymax = 1

    def y(v: float) -> float:
        return y0 + pad_t + ph - (v / ymax) * ph

    parts: list[str] = []
    parts.append(f'<text x="{x0 + pad_l}" y="{y0 + 18}" font-size="14" font-weight="600" fill="{INK}">{title}</text>')
    parts.append(f'<text x="{x0 + pad_l}" y="{y0 + 33}" font-size="11" fill="{MUTED}">mean ± std ({unit})</text>')

    # grid + y ticks (4)
    for i in range(5):
        v = ymax * i / 4
        yy = y(v)
        parts.append(f'<line x1="{x0 + pad_l}" y1="{yy:.1f}" x2="{x0 + pad_l + pw}" y2="{yy:.1f}" '
                     f'stroke="{GRID}" stroke-width="1"/>')
        parts.append(f'<text x="{x0 + pad_l - 8}" y="{yy + 4:.1f}" font-size="10" fill="{MUTED}" '
                     f'text-anchor="end" font-variant-numeric="tabular-nums">{fmt(v)}</text>')
    # baseline
    by = y(0)
    parts.append(f'<line x1="{x0 + pad_l}" y1="{by:.1f}" x2="{x0 + pad_l + pw}" y2="{by:.1f}" '
                 f'stroke="{BASE}" stroke-width="1.5"/>')

    n = len(items)
    slot = pw / n
    bar_w = min(96, slot * 0.42)
    for i, it in enumerate(items):
        cx = x0 + pad_l + slot * (i + 0.5)
        m = it["mean"] or 0
        s = it.get("std") or 0
        bh = (m / ymax) * ph
        bx = cx - bar_w / 2
        byy = by - bh
        tip = it.get("tip", "")
        parts.append(
            f'<g><title>{tip}</title>'
            f'<rect x="{bx:.1f}" y="{byy:.1f}" width="{bar_w:.1f}" height="{max(bh, 1):.1f}" '
            f'rx="4" fill="{it["color"]}"/></g>'
        )
        # error bar
        if s > 0:
            y_hi = y(m + s)
            y_lo = y(max(0, m - s))
            parts.append(f'<line x1="{cx:.1f}" y1="{y_hi:.1f}" x2="{cx:.1f}" y2="{y_lo:.1f}" '
                         f'stroke="{INK2}" stroke-width="1.5"/>')
            cap = 7
            parts.append(f'<line x1="{cx - cap}" y1="{y_hi:.1f}" x2="{cx + cap}" y2="{y_hi:.1f}" '
                         f'stroke="{INK2}" stroke-width="1.5"/>')
            parts.append(f'<line x1="{cx - cap}" y1="{y_lo:.1f}" x2="{cx + cap}" y2="{y_lo:.1f}" '
                         f'stroke="{INK2}" stroke-width="1.5"/>')
        # direct value label
        parts.append(f'<text x="{cx:.1f}" y="{byy - 8:.1f}" font-size="13" font-weight="700" '
                     f'fill="{INK}" text-anchor="middle" font-variant-numeric="tabular-nums">'
                     f'{fmt(m)}</text>')
        # category label under baseline
        parts.append(f'<text x="{cx:.1f}" y="{by + 22:.1f}" font-size="12" fill="{INK2}" '
                     f'text-anchor="middle">{it["label"]}</text>')
    return "".join(parts)


def build_svg(batch_dir: Path, summary: dict) -> Path:
    modes = summary["modes"]
    W, H = 980, 460
    svg: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" '
        f'font-family="system-ui,-apple-system,&quot;Segoe UI&quot;,sans-serif" role="img" '
        f'aria-label="Comparison of timeout switch and short-window replication">',
        f'<rect width="{W}" height="{H}" fill="{SURFACE}"/>',
        f'<text x="40" y="34" font-size="19" font-weight="700" fill="{INK}">'
        f'双路径代理：超时切换 vs 短窗口主动复制</text>',
        f'<text x="40" y="56" font-size="12.5" fill="{INK2}">'
        f'真实回环 UDP 连接 · 主 8±2ms / 备 30±5ms · cut {summary.get("scenario", {}).get("outage_ms")} ms '
        f'后回放 · 每策略 {min((modes.get(m, {}).get("runs", 0) for m in MODE_ORDER), default=0)} 次重复（误差棒=±1 std）</text>',
    ]
    # legend (top-right)
    lx = W - 360
    for i, m in enumerate(MODE_ORDER):
        x = lx + i * 175
        svg.append(f'<rect x="{x}" y="24" width="14" height="14" rx="3" fill="{MODE_COLOR[m]}"/>')
        svg.append(f'<text x="{x + 21}" y="36" font-size="12.5" fill="{INK2}">{MODE_LABEL[m]}</text>')

    def item(mode: str, key: str, label: str, fmt, unit: str) -> dict:
        e = modes.get(mode, {}).get(key, {"mean": None, "std": None})
        return {"label": label, "mean": e["mean"], "std": e["std"],
                "color": MODE_COLOR[mode],
                "tip": f"{MODE_LABEL[mode]} · {key}: mean={fmt(e['mean'])} std={fmt(e['std'])} "
                       f"n={e.get('n', 0)}"}

    panel1 = _svg_panel(
        30, 80, 455, 340, "故障恢复时间（cut → 有序流越过故障点）", "ms",
        [item("timeout", "recovery_target_ms", "timeout 切换", ms, "ms"),
         item("replica", "recovery_target_ms", "短窗口复制", ms, "ms")],
        "recovery_target_ms", lambda v: f"{v:.0f}",
    )
    panel2 = _svg_panel(
        505, 80, 445, 340, "接收端重复载荷流量", "KiB",
        [item("timeout", "receiver_dup_payload_bytes", "timeout 切换",
              lambda v: f"{v/1024:.0f}", "KiB"),
         item("replica", "receiver_dup_payload_bytes", "短窗口复制",
              lambda v: f"{v/1024:.0f}", "KiB")],
        "receiver_dup_payload_bytes", lambda v: f"{v/1024:.0f}",
    )
    svg.append(panel1)
    svg.append(panel2)
    svg.append(f'<text x="40" y="{H - 14}" font-size="11" fill="{MUTED}">'
               f'注：两面板量纲不同，使用独立纵轴；原始数据见 results.csv / summary.md。'
               f'柱子为均值，误差棒为样本标准差。</text>')
    svg.append("</svg>")
    path = batch_dir / "comparison.svg"
    path.write_text("\n".join(svg), encoding="utf-8")
    return path


def build_report(batch_dir: str | Path) -> Path:
    batch_dir = Path(batch_dir)
    runs = collect_runs(batch_dir)
    summary = aggregate(runs)
    (batch_dir / "aggregate.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True, allow_nan=False),
        encoding="utf-8",
    )
    md = build_markdown(batch_dir, runs, summary)
    if runs:
        build_svg(batch_dir, summary)
    return md


def main() -> int:
    import argparse
    ap = argparse.ArgumentParser(description="Rebuild summary.md and comparison.svg from a batch dir")
    ap.add_argument("batch_dir")
    args = ap.parse_args()
    print(build_report(args.batch_dir))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
