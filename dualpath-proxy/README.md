# 本地双路径数据代理：切换恢复 vs 短窗口复制

一个纯 Python 标准库实现的本地双路径可靠数据代理实验台。同一条逻辑字节流在
**主路径（低时延）** 与 **备路径（高时延）** 上传输；故障注入采用**真实本地
UDP/TCP 连接 + 用户态链路仿真器的时延/抖动 + 断连扣留与回放**。实验对比两种
恢复策略的**恢复时间**与**重复流量**：

| 策略 | 行为 | 恢复依赖 | 重复流量 |
|---|---|---|---|
| `timeout`（等待超时切换） | 新数据只走主路径；队首段 RTO 到期后判定主路径故障，切换到备路径，**只重传当前仍未确认的窗口段** | RTO + 备路径时延 | 仅未确认窗口的重传 + 旧路径回放造成的少量重复 |
| `replica`（短窗口主动复制） | 发送窗口保持很短（默认 12 段 ≈ 12 KiB），窗口内每个新段同时在主路径发送、并在备路径主动复制一份 | 备路径上已在途的副本（无需等超时） | 每个段有一份备路径副本（窗口滑动，任一瞬间双发量有界） |

接收端按共享字节序号重组有序字节流，正确处理：乱序到达、重复副本、切换后
才晚到的旧主路径**数据**、以及晚到的旧主路径 **ACK**（累计 ACK + SACK，
状态只单调前进）。发送端在任何路径切换后都不会重发整个流。

## 拓扑

```
 数据源(bench 线程)                接收校验(bench sink 线程)
      │ TCP 48000 (单连接)              ▲ TCP 48001 (有序字节流)
      ▼                                 │
 ┌──────────────────────┐      ┌──────────────────────┐
 │   dualpath.proxy     │      │  dualpath.receiver   │
 │  SenderEngine        │      │  ReceiverEngine      │
 │  序号/窗口/ACK/重传   │      │  重排缓存/去重/SACK   │
 └───┬──────────────┬───┘      └──▲──────────────▲───┘
     │ UDP 48010    │ UDP 48020  │ UDP 48012    │ UDP 48022
     ▼              ▼            │              │
 ┌─────────────────────────────────────────────────────────┐
 │              dualpath.emulator（真实 UDP 中继）          │
 │  primary: 48011→48012 fwd / 48013→48010 rev           │
 │           单向时延 8±2 ms                               │
 │  backup : 48021→48022 fwd / 48023→48020 rev           │
 │           单向时延 30±5 ms                              │
 │  控制通道 TCP 48030: cut / replay / ping / stats       │
 │  cut：延迟堆中未投递帧 + 中断期间到达帧全部扣留（不丢）  │
 │  replay：扣留批次按原顺序经延迟管线重新注入               │
 └─────────────────────────────────────────────────────────┘
```

所有端点都是 `127.0.0.1` 上的真实 socket（路径腿为 UDP 数据报，前端/校验腿为
TCP 字节流）；时延、抖动、断连、回放都在仿真器进程内真实调度，不是内存 mock
（内存 mock 仅用于 `tests/` 中的快速场景测试）。

## 目录

```
dualpath-proxy/
├── dualpath/
│   ├── protocol.py    # 帧编解码（15B 头）、DATA/ACK/FIN、SACK 块
│   ├── util.py       # 单调时钟、JSONL 日志、RunConfig、端口规划
│   ├── engine.py     # SenderEngine（窗口/ACK/SACK/RTO/切换/复制）
│   │                 # ReceiverEngine（有序重组/去重/ACK+SACK）
│   ├── emulator.py    # 双链路 UDP 中继：时延抖动堆 + cut/hold/replay + 控制口
│   ├── proxy.py      # 代理进程：TCP 前端 + 双 UDP 路径套接字
│   ├── receiver.py   # 接收进程：双 UDP 套接字 + TCP 下沉
│   ├── metrics.py    # JSONL 日志分析、恢复/流量指标、重传不变量因果校验
│   ├── bench.py      # 编排：拉起进程、按序号触发 cut、定时 replay、校验、出指标
│   └── report.py     # 聚合 aggregate.json + summary.md + comparison.svg
├── tests/test_dualpath.py   # 7 个 unittest（编解码/重组/ACK 单调性/切换/全场景）
└── experiments/results/     # 每批次一个 batch_<时间戳>/，latest 软链指向最新
```

## 快速开始

依赖：Python 3.11+ 标准库（无需第三方包）。

```bash
cd dualpath-proxy

# 1) 单元 + 内存双路径场景测试（约 1 秒）
python3 -m unittest discover -s tests -v

# 2) 快速冒烟：2 策略 × 1 次，32 KiB 流
python3 -m dualpath.bench --quick

# 3) 正式对比：2 策略 × 6 次，256 KiB 流（默认参数）
python3 -m dualpath.bench --repeats 6

# 4) 从已有批次重新生成报告/图表
python3 -m dualpath.report experiments/results/batch_<时间戳>
```

常用参数：`--size`（流字节）、`--fault-at`（发送到该序号段时触发 cut）、
`--outage-ms`（主路径中断时长，之后 replay）、`--rto-ms`（timeout 策略 RTO）、
`--mss`、`--window`（发送/复制窗口段数）、`--modes timeout,replica`、`--repeats`。

每轮产物在 `experiments/results/batch_*/<mode>_r*/`：

- `run_config.json` / `run_meta.json`：本轮参数与触发/校验元数据；
- `input.bin` / `output.bin`：源负载与接收端还原字节（SHA-256 比对）；
- `proxy.jsonl` / `receiver.jsonl` / `emu.jsonl`：全事件日志
  （`tx`、`ack`、`switch`、`deliver`、`dup`、`rx_data`、`relay`、`cut`、`replay` 等，
  时间戳为跨进程一致的 `CLOCK_MONOTONIC` 纳秒）；
- `metrics.json`：本轮全部指标。

批次目录另有 `results.csv`（每行一轮）、`aggregate.json`（均值/标准差）、
`summary.md`（完整报告）、`comparison.svg`（双面板对比图）。

## 指标定义

- **recovery_target_ms（主指标）**：仿真器 `cut` 生效时刻 → 接收端累计有序
  偏移首次达到 `fault_at + MSS`（触发段的末尾，即故障点）的时间。
- **switch_delay_after_cut_ms**：仅 timeout 模式，代理发出 `switch` 事件相对
  cut 的延迟（≈ RTO − 队首段已在途年龄）。
- **max_delivery_gap_ms**：故障邻域内接收端相邻两次有序投递的最大间隔。
- **receiver_dup_payload_bytes**：接收端实际判定为重复（已投递或已缓存）的
  DATA 载荷字节——真实重复流量。
- **tx_replica_payload_bytes / tx_retx_payload_bytes**：发送端主动复制 /
  超时切换重传的载荷字节（按 `tx.reason` 统计）。
- **tx_wire_primary/backup_bytes**：两条路径上的完整帧字节（含 15 B 头）。
- **e2e_transfer_ms**：bench 源线程开始连接 → sink 收满 `size` 字节。
- **udp_frame_gap / frame_accounting_ok**：真实 socket 帧账目交叉核对——代理
  `tx` DATA 帧数 == 仿真器前向 `relay` DATA 帧数 == 接收端 `rx_data` 帧数；
  非零说明回环 UDP 栈在突发时丢弃了数据报（测量环境伪影，会使接收端重复
  字节少计）；`summary.md` 的“帧账目”行给出每策略三者一致的轮数。所有 UDP
  端点设置 4 MiB 收发缓冲（内核按 `rmem_max` 截断并在 `emu_link_up` /
  `*_path_up` 日志中记录实际值），回放批次按 1 ms/帧节奏经延迟管线注入，
  避免人为微突发。

## 正确性保证（每轮自动校验）

1. `output.bin` SHA-256 == `input.bin` 且长度相等（`integrity_ok`）；
2. 代理引擎内置守卫：任何 `retx` 帧的序号若已不在未确认集合则记录
   `INVARIANT_VIOLATION` 且不发送；
3. `metrics.check_retx_never_acked` 按日志因果重放 ACK/重传事件，确认每个
   重传序号在发送时确实未被确认；
4. 切换事件 `unacked_count ≤ window` 且切换重传字节 ≤ `window × MSS`
   （`invariant_ok`）——切换只重传短窗口内未确认内容，绝不重发整个流；
5. 测试覆盖：乱序+重复+迟到回放重组、旧 ACK 单调性、无 ACK 时 RTO 切换的
   重传集合、以及带 cut/replay 的完整内存双路径场景（两策略各一）；
6. 帧账目闭环：每轮交叉核对发送/中继/接收三处 DATA 帧数（`udp_frame_gap=0`），
   并由 `results.csv` 与 `summary.md` 记录，保证重复流量指标不被 socket 丢帧污染。

## 实验场景时序

1. 三进程启动，bench 的 sink 线程先连上接收端 TCP 并开始读；
2. 源线程连代理 TCP，发送确定性伪随机字节流后半关闭；
3. 代理按窗口发送；bench 尾追 `proxy.jsonl`，在首个 `new` 且
   `seq ≥ fault_at` 的 `tx` 事件时向仿真器发 `cut primary`；
4. 仿真器扣留主路径双向在途帧；timeout 策略在 RTO 后切换备路径并重传
   未确认窗口；replica 策略凭备路径副本直接恢复；
5. `outage_ms` 后 bench 发 `replay`，旧主路径批次（数据 + 回放后接收端
   产生的 ACK）按 1 ms/帧节奏经延迟管线晚到，接收端/发送端各自去重与单调应用；
6. sink 收满全流 → 哈希校验 → 分析日志出指标；每策略重复 6 次取 mean±std。

## 实测结论

**默认场景正式批次 `batch_20261205_013219`（2 策略 × 6 次；`experiments/results/latest`
软链指向它，自动报告 `summary.md`、图表 `comparison.svg`）**：256 KiB 确定性流、
故障注入点 seq≥65536、主路径中断 450 ms 后回放、RTO=120 ms、窗口 12 段 × 1024 B；
主路径单向时延 8±2 ms、备路径 30±5 ms，全部为真实回环 UDP/TCP 连接。

| 指标（mean ± std，n=6） | timeout（等超时切换） | replica（短窗口主动复制） |
|---|---:|---:|
| **恢复时间**：cut → 接收端有序偏移越过故障目标点 | **144.1 ± 7.9 ms** | **34.1 ± 0.8 ms** |
| 切换决策延迟（相对 cut） | 102.2 ± 8.0 ms | — |
| 故障邻域最大投递间隔 | 149.0 ± 9.1 ms | 30.3 ± 4.0 ms |
| 端到端传输耗时 | 1260.0 ± 22.8 ms | 759.4 ± 28.4 ms |
| 接收端实际重复载荷 | **12.0 KiB（恰好 1 个窗口）** | **256.0 KiB（恰好整流一份副本）** |
| 切换重传载荷 | 12.0 KiB（12 段 = window×MSS） | 0 |
| 主动复制载荷 | 0 | 256.0 KiB（每段一份备路径副本） |
| 主/备路径线字节（含帧头） | 69.5 / 202.4 KiB | 259.8 / 259.8 KiB |

- **恢复时间相差约 4.2×**：replica 的备路径副本在 cut 发生时已在备路径在途，
  恢复只受备路径单向时延约束（≈30 ms 加少量调度抖动）；timeout 必须先等队首段
  RTO 到期（平均 cut 后 102 ms 才做出切换决策——RTO 120 ms 减去队首段已在途
  年龄），再在备路径重传整个未确认窗口（再加 ≈30 ms 时延），合计 ≈144 ms。
- **重复流量相差约 21×**：timeout 全部 6 轮接收端重复载荷恒为 12 KiB——切换
  重传集合恰好是当时未确认的 12 个窗口段，旧主路径回放帧与重传覆盖同一批序号，
  因而**切换从不重发整个流**（流为 256 KiB）；replica 每个段在两条路径各发一份，
  接收端重复恒为整流 256 KiB，与发送端 `tx_replica_payload_bytes` 严格对齐。
- **正确性与账目**：12/12 轮 `output.bin` 与 `input.bin` SHA-256 一致；
  `check_retx_never_acked` 因果重放零违规；引擎守卫与 `invariant_ok` 全部通过；
  三方帧账目（代理 `tx` DATA 帧数 == 仿真器前向 `relay` 帧数 == 接收端
  `rx_data` 帧数）12/12 轮 `udp_frame_gap=0`。
- **参数敏感性批次 `batch_20261205_013205`（2×3，RTO=200 ms / outage=800 ms）**：
  timeout 恢复升至 **224.3 ± 1.4 ms**（切换延迟 182.8 ± 1.6 ms ≈ RTO − 队首年龄，
  再加备路径时延），replica 仍为 **34.4 ± 0.1 ms**；两策略重复字节仍严格为
  12 KiB / 256 KiB，帧账目 6/6 一致——timeout 的恢复时间随 RTO 线性变化，
  replica 的恢复只由备路径时延决定。
- **测量保真度插曲（发现 → 加固 → 复跑）**：更早的长中断批次
  `batch_20261205_010217`（旧版回放无节奏）中，帧账目核对发现 replica 一轮
  512 个发送 DATA 帧中有 37 个主路径回放帧未到达接收端应用：它们集中在回放后
  22–26 ms 的 ~40 帧、约 4 ms 微突发簇内，而接收端逐条同步刷日志的排空速度约
  0.3 ms/帧、处理滞后达 ~37 ms，定位为回环 UDP 接收缓冲溢出丢帧（仿真器
  `sendto` 均成功、接收端无错误日志）。因备路径副本完整，SHA-256 仍通过，
  但该轮接收端重复字节少计约 15%。加固措施：所有 UDP 端点请求 4 MiB 收发缓冲
  （本环境内核实际授予 425984 B，记录在 `*_path_up` / `emu_link_up` 日志）、
  回放按 1 ms/帧 节奏经延迟管线注入、`metrics` 增加三方帧账目交叉核对并进入
  CSV/报告。加固后的 `013205` 与 `013219` 全部轮次 `frame_gap=0`；修复前的
  默认 450 ms 主批次 `batch_20261205_005905` 当时即零丢帧，其数字与最终批次
  一致（timeout 144.2±5.1 vs 144.1±7.9；replica 33.4±1.0 vs 34.1±0.8）。

```bash
cd dualpath-proxy
python3 -m unittest discover -s tests                          # 7/7 通过
python3 -m dualpath.bench --repeats 6                          # 重建默认正式批次并刷新 latest
python3 -m dualpath.bench --repeats 3 --rto-ms 200 --outage-ms 800   # RTO/中断敏感性
python3 -m dualpath.bench --quick                              # 32 KiB 快速冒烟（约 3 秒）
python3 -m dualpath.report experiments/results/batch_20261205_013219  # 仅重建报告/图
```

批次索引：`batch_20261205_013219`（最终 2×6 默认场景，即 `latest`）、
`batch_20261205_013205`（RTO=200/outage=800 敏感性 2×3）、
`batch_20261205_013145`（加固后 quick 冒烟）、
`batch_20261205_005905`（加固前主 2×6，默认参数下零丢帧）、
`batch_20261205_004625`（早期 quick 冒烟）。每个批次的 `summary.md` 含完整
均值/标准差表与每次运行明细，`comparison.svg` 为双面板对比图，`results.csv`
为逐轮原始指标。
