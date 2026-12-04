# 本地双路径数据代理 —— 策略对比实验报告

- 批次目录: `batch_20261205_013219`
- 场景: 流大小 262144 B，断连注入点 seq≥65536 （目标点 66560），主路径中断 450.0 ms 后回放扣留帧
- 参数: MSS=1024 B，发送窗口=12 段，timeout 模式 RTO=120.0 ms；主路径单向时延 8±2 ms，备路径 30±5 ms（真实 UDP 回环 + 仿真器）

## 1. 汇总结果（每策略 6 次重复，mean ± std）

| 指标 | timeout（等超时切换） | replica（短窗口主动复制） |
|---|---:|---:|
| **恢复时间**：cut→接收端越过故障目标点 | 144.1 ms ± 7.9 ms | 34.1 ms ± 0.8 ms |
| 切换决策延迟（相对 cut） | 102.2 ms ± 8.0 ms | — |
| 接收端最大投递间隔 | 149.0 ms ± 9.1 ms | 30.3 ms ± 4.0 ms |
| 端到端传输耗时 | 1260.0 ms ± 22.8 ms | 759.4 ms ± 28.4 ms |
| 接收端实际收到的重复载荷 | 12.0 KiB ± 0.0 KiB | 256.0 KiB ± 0.0 KiB |
| 主动复制载荷（replica 模式） | 0.0 KiB ± 0.0 KiB | 256.0 KiB ± 0.0 KiB |
| 重传载荷（仅未确认段） | 12.0 KiB ± 0.0 KiB | 0.0 KiB ± 0.0 KiB |
| 主路径线字节（含帧头） | 69.5 KiB ± 2.4 KiB | 259.8 KiB ± 0.0 KiB |
| 备路径线字节（含帧头） | 202.4 KiB ± 2.4 KiB | 259.8 KiB ± 0.0 KiB |
| 切换时重传段数 | 12.0 ± 0.0 | 0.0 ± 0.0 |

完整性校验：timeout: 6/6 字节哈希一致，不变量 6/6；replica: 6/6 字节哈希一致，不变量 6/6

帧账目（真实 socket 计数交叉核对）：timeout: 帧账目一致 6/6 （代理 tx DATA == 仿真器前向 relay == 接收端 rx_data）；replica: 帧账目一致 6/6 （代理 tx DATA == 仿真器前向 relay == 接收端 rx_data）

## 2. 每次运行明细

| 模式 | 重复 | 完整性 | 不变量 | 恢复 ms | 切换延迟 ms | 重复载荷 B | 重传载荷 B | 复制载荷 B | 端到端 ms |
|---|---:|:---:|:---:|---:|---:|---:|---:|---:|---:|
| timeout switch | 1 | ✅ | ✅ | 137.5 ms | 99.2 ms | 12288 | 12288 | 0 | 1262.2 ms |
| timeout switch | 2 | ✅ | ✅ | 141.0 ms | 98.8 ms | 12288 | 12288 | 0 | 1265.8 ms |
| timeout switch | 3 | ✅ | ✅ | 157.4 ms | 118.6 ms | 12288 | 12288 | 0 | 1298.1 ms |
| timeout switch | 4 | ✅ | ✅ | 149.8 ms | 99.8 ms | 12288 | 12288 | 0 | 1228.3 ms |
| timeout switch | 5 | ✅ | ✅ | 139.2 ms | 97.8 ms | 12288 | 12288 | 0 | 1251.8 ms |
| timeout switch | 6 | ✅ | ✅ | 139.5 ms | 99.1 ms | 12288 | 12288 | 0 | 1253.6 ms |
| short-window replica | 1 | ✅ | ✅ | 33.7 ms | — | 262144 | 0 | 262144 | 816.9 ms |
| short-window replica | 2 | ✅ | ✅ | 34.3 ms | — | 262144 | 0 | 262144 | 754.9 ms |
| short-window replica | 3 | ✅ | ✅ | 35.1 ms | — | 262144 | 0 | 262144 | 745.5 ms |
| short-window replica | 4 | ✅ | ✅ | 33.2 ms | — | 262144 | 0 | 262144 | 742.8 ms |
| short-window replica | 5 | ✅ | ✅ | 33.6 ms | — | 262144 | 0 | 262144 | 747.3 ms |
| short-window replica | 6 | ✅ | ✅ | 35.0 ms | — | 262144 | 0 | 262144 | 749.1 ms |

## 3. 正确性与关键不变量

1. **有序复原**：接收端按共享字节序号重组；乱序段进入重排缓存，重复/迟到副本（含 cut 后回放的旧主路径数据、备路径复制副本）按 `seq < recv_next` 或已在缓存中判定为重复并丢弃，输出字节与输入 SHA-256 一致。
2. **迟到 ACK 安全**：ACK 携带累计 `ack=recv_next` 与 SACK 块；发送端状态只单调前进，迟到/旧 ACK 不会回退窗口；SACK 精确标记已收段。
3. **只重传未确认内容**：切换事件日志中的 `unacked_seqs` 数量 ≤ 发送窗口；日志因果回放校验 `check_retx_never_acked` 对所有重传帧确认其序号当时未被 ACK；切换重传字节 ≤ `window × MSS`，**不存在因切换重发整个流**（流大小 262144 B）。
4. **断连回放真实发生**：仿真器 `cut` 时把延迟堆中未投递帧与中断期间到达帧全部扣留，`replay` 时按原顺序经延迟管线重新注入；每轮 `emu.jsonl` 记录 `cut/replay/relay` 事件，可核对旧路径数据与 ACK 在切换后才到达。
5. **真实 socket 帧账目闭环**：所有 UDP 端点设置 4 MiB 收发缓冲，回放批次按 1 ms/帧 节奏注入以避免人为微突发；`metrics` 交叉核对代理 `tx` DATA 帧数、仿真器前向 `relay` 帧数与接收端 `rx_data` 帧数，三者必须相等（`udp_frame_gap=0`），确保重复流量统计没有被内核缓冲丢帧污染。

## 4. 复现方式

```bash
cd dualpath-proxy
# 完整对比（2 策略 × 6 重复）
python -m dualpath.bench --repeats 6
# 快速冒烟（1 次、32 KiB）
python -m dualpath.bench --quick
# 仅跑单元/集成测试（纯内存假链路，含 cut/replay 时序）
python -m unittest discover -s tests -v
```

产物：每轮目录含 `run_config.json`、`run_meta.json`、`metrics.json`、`input.bin`、`output.bin` 及 `proxy/receiver/emu.jsonl` 全事件日志；批次目录含 `results.csv`、`aggregate.json`、`comparison.svg`。

## 5. 结论解读

- **恢复时间**：timeout 平均 144.1 ms，replica 平均 34.1 ms；主动复制把故障恢复缩短约 4.2×（复制副本在 cut 时已在备路径在途，恢复只受备路径时延约束；timeout 需先等 RTO 再走备路径重传未确认窗口）。
- **重复流量**：接收端实测重复载荷 timeout 平均 12.0 KiB，replica 平均 256.0 KiB；复制策略以约 21× 的重复接收流量换取更快恢复（每个段在短窗口内双发；timeout 仅重传未确认窗口，外加回放旧路径副本造成的少量重复）。
