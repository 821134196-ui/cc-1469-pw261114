# msgpush — 消息推送网关（分段调度、背压与生命周期）

面向两类客户端：**只读慢速客户端**（读取慢、可能暂停、随时断开）和**及时消费的
客户端**（希望小消息尽快到达）。网关把大负载切成段，在有限的内存窗口内轮流发送，
客户端按段（或整条消息）发送累积确认，服务器只保留未确认的段。

全部实现为无第三方依赖的 Python 包，`python3 -m msgpush` 即可复现下面的实验。

## 设计要点

| 关注点 | 机制 | 代码 |
| --- | --- | --- |
| 封装 | 长度前缀 + 魔数/版本/类型/标志/流/消息/序号/总段数 + CRC32；DATA / ACK / CONTROL 三类帧；增量解码器可容忍任意字节切分 | `msgpush/protocol.py` |
| 接收确认 | 每消息**累积确认** `acked_upto`；收到确认前段数据一直保留，确认后立即释放；ACK 必须单调且不超过已发送段数 | `msgpush/engine.py:` `Gateway.ack` |
| 分段调度 | `whole`：一条消息的段连续发送（非抢占 FIFO）；`rr`：每轮每个消息发一段。可按流切换，运行期切换 | `msgpush/engine.py:` `_Stream.pick` / `set_mode` |
| 小消息获得机会 | `rr` 下小消息排在下一轮，而不是等整个大负载耗尽；`tail` 实验中最先完成的从 `big-48@23` 变成 `small-1@4` | `comparison_runs()` |
| 暂停时有限保留 | 暂停只阻止**新编码**；在途帧仍可被客户端确认释放。新发布会按 `max_buffer_bytes` 硬上限接受或拒绝（`Backpressure`），绝不无界增长 | `Gateway.pause` / `publish` |
| 断开 | `CONTROL close` → 丢弃全部待发消息/段，`retained_bytes` 归零，后续发布 `StreamClosed` | `Gateway.disconnect` |
| 慢客户端 | 客户端有界收件箱 + 每 tick 只解码 `drain_per_tick` 帧；服务器窗口 `window_segments` 限制在途段，慢读反压发送端 | `msgpush/session.py` |

### 一次确认只付一次内存

`retained_bytes` 是服务器唯一的内存账本：发布会增加，累积确认会减少，`backpressure`
在增加前检查上限。窗口 `outstanding` 是发出去但未确认的段数，它限制“在途”而不限制
“在内存”——两者分开统计才能看到暂停/慢读时谁在占用内存。

## 复现

```bash
python3 -m msgpush                      # 打印生命周期表 + 调度对比表
python3 -m msgpush --out artifacts      # 同时写 JSON（事件级轨迹可重放）
python3 -m msgpush.server_demo          # 真实 TCP 回环上的同一组操作
python3 -m unittest discover -s tests   # 39 个测试（含 5 个真实 socket 用例）
```

`artifacts/lifecycle.json` 与 `artifacts/comparison.json` 包含逐个 tick 的
`publish / send / ack / complete / pause / resume / disconnect` 事件，
可以按 `tick` 重放任意一步的状态。

## 三次可重放操作（pause / resume / disconnect）

配置：`segment=64B, window=4, cap=1024B, client drain=1 帧/tick`，数据不落盘、
全部经真实编解码器（命令是 CONTROL 帧、数据是 DATA 帧、确认是 ACK 帧）。

支持流 `rr`，大消息 12 段（768B），另有一条 1 段小消息；每 tick 只发 1 帧、
客户端也只解 1 帧，所以队列会真实堆积。

| 步骤 | 保留字节 | 待发 | 未发段 | 服务器已发/已确认 | 状态 |
| --- | ---: | ---: | ---: | ---: | --- |
| before-pause @4 | 576 | 1 msg / 12 seg | 9 | 4 / 4 | paused=False |
| pause@4（CONTROL pause） | 576 | 1 / 12 | 9 | 4 / 4 | paused=True |
| 暂停窗口 @4..9 | 576 | 1 / 12 | 9 | 4 / 4 | **暂停期间新编码 = 0** |
| 暂停中发布 @9 | 592 | 2 / 13 | 10 | 4 / 4 | 16B 接受（576+16≤1024）；512B 被拒（592+512>1024） |
| resume@10（CONTROL resume） | 592 | 2 / 13 | 10 | 4 / 4 | paused=False |
| resume 后 @10..19 | 0 | 0 / 0 | 0 | 14 / 14 | 窗口重新流动，全部确认 |
| disconnect@22（CONTROL close） | 0 | 0 / 0 | 0 | 16 / 16 | closed=True，丢弃 2 msg / 8 seg / 384B |

三个可重放断言：

1. **暂停**：`sent_added_while_paused == 0`（服务器不再编码新帧），保留字节始终 ≤ cap；
   暂停期间发布只按上限接受/拒绝，不因暂停无限堆积；被拒时返回 `held/incoming/cap`。
2. **恢复**：恢复后窗口重新流动，`server_acked_segments` 从 4 增加到 14，
   `pending_segments` 归零（未发段在 10..19 之间全部发出并确认）。
3. **断开**：断开前存在 2 条待发消息、8 段、384B；断开后全部归零，
   再次发布得到 `StreamClosed`，客户端收件箱清空后不会再收到帧。

同一组操作在真实 TCP socket 上也能看到（`python3 -m msgpush.server_demo`）：
暂停时 `sent` 计数冻结、保留字节停在 cap 上，恢复后完成，关闭后 `retained=0`。

## 整消息调度 vs 分段轮转：内存峰值与完成顺序

对比配置：`segment=64B, window=8, cap=65536B, client drain=2 帧/tick, 400 ticks`。

### 工作负载 tail（48 段大消息 + 3 条小消息）

| 模式 | 内存峰值 | 完成顺序 | 大消息完成 | 首条小消息完成 |
| --- | ---: | --- | ---: | ---: |
| whole | 3072 B | big-48, small-1, small-2, small-3 | tick 23 | tick 24 |
| rr | 3072 B | small-1, small-2, small-3, big-48 | tick 25 | **tick 4** |

- 峰值相同（全部待发内容本来就要保留，两者都必须持有全部未确认段）。
- **完成顺序完全不同**：`rr` 让 3 条小消息在 tick 4/5/6 完成，代价是大消息推迟到 tick 25
  （+2 tick）。这正是“大负载分段后小消息也能获得发送机会”的量化结果。

### 工作负载 stream（1 条 40 段大消息 + 每 tick 5 条 8B 小消息，共 500 条）

| 模式 | 内存峰值 | 峰值待发消息 | 大消息完成 | 首条小消息完成 | 最后一条小消息完成 |
| --- | ---: | ---: | ---: | ---: | ---: |
| whole | 2720 B | 340 | **tick 19** | tick 20 | tick 269 |
| rr | **4232 B** | 314 | tick 269 | **tick 4** | tick 256 |

- **内存峰值出现方向性差异**：`rr` 峰值 4232B，比 `whole` 的 2720B 高 55%。
  原因：`rr` 每 9 帧才发送 1 段大消息，大消息要一直保留到 tick 269；期间 500 条小消息
  持续到达并待发，叠加出更高水位。`whole` 在 tick 19 就消化掉大消息，之后只剩小消息
  流动，水位更低。
- **完成顺序**：`whole` 先大后小（大消息 tick 19，小消息 tick 20 起）；`rr` 先小后大
  （首条小消息 tick 4，大消息拖到 tick 269）。
- 两种模式都完成了全部 501 条消息，说明是公平性/内存的权衡，而非正确性差异。

结论：`rr` 用小消息延迟（首条小消息 20→4 tick）换更大保留峰值（+55%）和大消息
完成延迟（19→269 tick）；`whole` 相反。网关提供了 `set_mode` 按流、按运行期切换，
上层可对“及时消费”的流用 `rr`，对“只需最终完整”的流用 `whole`，并用
`max_buffer_bytes` 把峰值钉死在配置值上。

## 已知限制（有意暴露而非隐藏）

- **仅完成时确认 + 窗口小于消息段数会停顿**：客户端若只在整条消息到齐后才发一次
  累积确认，而 `window_segments < 该消息段数`，则窗口被占满后无法发送剩余段、也就
  永远等不到确认。`Gateway.stalled_streams()` 会报告该状态；部署时须保证
  `window_segments >= 最长消息段数`，或使用逐段确认。
- 断线不重传：`disconnect` 直接丢弃未确认内容，没有持久化/续传语义；
  需要时应在应用层另行记录。
- 单机内存模型：`retained_bytes` 只统计段载荷，不含帧头、对象与队列开销。

## 布局

```
msgpush/protocol.py   线格式、编解码、校验
msgpush/engine.py     网关：发布、调度、窗口、确认、暂停/恢复/断开
msgpush/session.py    慢客户端：有界收件箱、逐 tick 解码、编码确认
msgpush/simulate.py   确定性 tick 仿真、生命周期与调度对比、JSON 导出
msgpush/cli.py        命令行入口
msgpush/net.py        TCP 服务器 + 阻塞客户端（每连接一条流）
msgpush/server_demo.py 真实 socket 上的暂停/恢复/断开演示
tests/                协议 / 引擎 / 仿真 / CLI / 真实 socket 测试（39 项）
```
