# io_uring Buffer Ring Validator

面向“多个 worker 共享异步 I/O 提交队列/完成队列，注册缓冲区、取消请求、线程退出与 ring 回绕同时发生”的场景，提供一个**零第三方依赖、可重复运行的 Python 参考协议与故障验收器**。

它不依赖真实内核或 root 权限，而是在进程内显式建模：

- 单调序号 + mask 回绕的 SQ/CQ/注册缓冲区环；
- 唯一请求令牌、可复用 `bid` 与单调缓冲区化身；
- 取消围栏、晚到 CQE、重复 CQE、worker 退出和进程退出清理；
- 真实线程竞争的内核模型与 CQ 分发线程；
- 刻意不安全的朴素实现，用于稳定复现题面中的错配、覆盖和丢事件；
- 条目数/字节数双上限、高水位记账和配对吞吐/P99 门限。

## 题面风险与强制机制

| 题面风险 | 安全协议中的根因级约束 | 验收证据 |
| --- | --- | --- |
| 一个请求可能产生多个有效终态 | `RequestRecord` 使用终态 CAS；取消先安装唯一 `CANCELLED/EXIT_CANCELLED` 终态，后续 CQE 只能进入晚到/重复路径；terminal map 保留令牌用于幂等 | `terminal:exactly_one_record_per_token`、`canonical:r1_cancellation_is_unique_terminal_without_data` |
| CQE 按可复用 ring 槽或 `bid` 错配到新缓冲区 | CQE 始终按 `user_data -> request token` 路由；请求在提交时绑定 `bid + buffer_incarnation`；成功载荷还包含请求 ID 与 token 标签 | `payload_identity:*`、`canonical:reused_bid_has_new_incarnation_and_correct_data` |
| 缓冲区在旧请求/晚到事件结束前被下一次读取覆盖 | 每个空闲缓冲区在 buffer ring 中只有一个描述符；`acquire()` 弹出描述符并创建 lease，`release()` 仅在 CQE 处理、数据交接或取消对账后把描述符放回；取消后状态为 `draining` | `canonical:buffer_pinned_during_cancellation_drain`、`buffer:lease_balance` |
| 已取消请求的晚到成功结果提交业务数据 | 取消即返回无数据终态；晚到 READ CQE 被识别为 terminal record 的 late CQE，载荷只计数并丢弃，同时释放缓冲区和取消记录 | `canonical:r1_late_result_discarded_once`、`cancelled_no_business_data:*` |
| ring 索引连续推进但 CQE 实际未写入 | `SequenceRing.push()` 先写带逻辑序号标签的物理槽，再推进单调 tail；`pop()` 校验槽标签；所有发布 CQE 分配连续 `event_seq`。朴素对照单独制造 index-only advance | `canonical:cqe_event_sequence_contiguous`、naive `RING_INDEX_ADVANCED_WITHOUT_CQE` |
| ring 回绕后读到旧槽或另一请求数据 | 逻辑序号不回绕，物理位置用 `sequence & mask`，槽内保存 `Slot.sequence`；回绕后旧标签不匹配；新 lease 使用新 incarnation | `test_wrap_uses_monotonic_sequences_and_slot_tags`、naive `STALE_WRAPPED_CQE_DUPLICATE` |
| worker 线程退出时请求和 ring 槽泄漏 | `WorkerRegistry` 记录在线 worker；`deregister_worker()` 将其未终态请求按 `exit_cancelled` 围栏，并继续由共享运行时对账晚到 CQE | `canonical:worker_exit_fences_r3_and_reconciles_late`、8 worker × 180 操作线程压力 |
| 进程退出后留下永久占用槽位 | `close()` 停止接收新请求、取消全部未决请求、排空当前 CQ、强制对账剩余取消、清空三个 ring 并注销全部缓冲区；返回 `remaining_ring_slots=0` | `shutdown:no_occupied_ring_slots`、`shutdown:no_leased_buffers`、`shutdown:all_buffers_deregistered` |
| ring、请求、取消记录、缓冲区状态无限增长 | `Limits` 同时配置 ring 容量和 registry 条目上限；`BoundedMap/BoundedRing` 记账条目与估算字节，超限抛 `CapacityExceeded/RingFullError`；固定 `bytearray` 载荷本身有确定字节上限 | `memory:*`、`run_memory_pressure()` 精确触达四类上限 |
| 安全校验导致吞吐下降或 P99 超标 | 同一确定性请求/抖动/取消流配对运行 baseline 与 safe 队列模型；门限为吞吐比 `>= 0.75`、P99 比 `<= 1.15` | `performance.gates`，最近标准档约 `0.9999` / `1.0667` |

## 安全协议时间线

```text
注册阶段
  Limits 校验 -> 创建固定数量 RegisteredBuffer
  -> 每个 FREE buffer 对应一个 BufferDescriptor 放入 BufferRing
  -> SQ/CQ/BufferRing 均为 power-of-two SequenceRing

提交阶段（多 worker，同一把协议锁模拟原子发布边界）
  worker register
  -> 预留 active request 槽（硬上限）
  -> 从 BufferRing 弹出描述符，buffer incarnation 递增并创建 BufferLease
  -> 构造唯一 request token 和带身份指纹的 payload 模型
  -> SQE 写入 SQ 物理槽并推进单调 tail
  -> 返回 RequestHandle（本地 Event + Result）

内核模型 / 真实线程驱动
  pop SQE（FIFO，CANCEL 与 READ 都可能交错）
  -> READ：把确定性身份载荷写入当前 lease 的 bytearray，发布 CQE 到 CQ
  -> CANCEL：发布 cancel ACK CQE

完成阶段
  drain CQ -> 按 CQE.user_data 找 RequestRecord
  -> 校验 bid/incarnation/payload request id/token
  -> 首 CQE：CAS 到 COMPLETED/FAILED；复制或交接 payload；释放 lease；移入 terminal index
  -> 取消后 CQE：保留取消终态，丢弃 payload，记录 late discard；
     标记 CancellationRecord.late_cqe_seen；释放 lease；移入 terminal index
  -> 重复/孤儿 CQE：计数、隔离或去重，绝不第二次投递业务结果

退出阶段
  worker deregister -> 围栏该 worker 的活动请求
  runtime.close -> cancel-all -> drain CQ -> 无 CQE 的取消强制 EXIT_RECONCILED
  -> release all leases -> clear rings -> deregister buffers -> 输出零残留报告
```

## 目录结构

- `io_uring_buffer_ring_validator/models.py` — `Limits`、请求/缓冲区/取消/CQE 数据模型和终态集合。
- `io_uring_buffer_ring_validator/bounded.py` — `BoundedMap`、`BoundedRing`、`TraceLog` 和字节估算。
- `io_uring_buffer_ring_validator/rings.py` — 单调序号、mask 回绕、槽位标签和高水位。
- `io_uring_buffer_ring_validator/buffers.py` — 注册缓冲区池、描述符环和 incarnation lease。
- `io_uring_buffer_ring_validator/payload.py` — 带 magic/request id/token 标签的确定性载荷信封。
- `io_uring_buffer_ring_validator/runtime.py` — 安全共享运行时、终态机、CQE 路由、取消和关闭。
- `io_uring_buffer_ring_validator/kernel.py` — 同步内核剧本助手与真实线程 `ThreadedKernelDriver`。
- `io_uring_buffer_ring_validator/verifier.py` — 独立不变量审计和关闭检查。
- `io_uring_buffer_ring_validator/benchmark.py` — 配对确定性吞吐/P99 模型与 SLO 门限。
- `io_uring_buffer_ring_validator/naive.py` — 不安全朴素对照和六类病理复现。
- `io_uring_buffer_ring_validator/scenario.py` — 规范混沌、ring 回绕矩阵、线程压力、内存压力和聚合。
- `io_uring_buffer_ring_validator/acceptance.py`、`cli.py`、`__main__.py` — 报告生成与命令行入口。
- `tests/` — 22 个 `unittest` 用例，覆盖环、有界容器、缓冲区、协议、场景、并发、SLO 和 CLI。
- `validate.py`、`run_acceptance.py`、`run_checks.sh` — 根入口和一键检查。
- `artifacts/io-uring-buffer-ring-report.json` — 最近一次完整验收报告。
- `artifacts/acceptance-summary.json` — 机器可读门禁摘要。
- `artifacts/trace.jsonl` — 规范混沌剧本的逐事件轨迹。

## 一分钟运行

```bash
# 编译、22 个单元测试、标准档完整验收并刷新 artifacts/
./run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 完整验收（标准 SLO + 8 worker × 180 操作线程压力）
python3 -m io_uring_buffer_ring_validator acceptance

# 快速验收（4 worker × 60 操作、1024 次 SLO 模型）
python3 validate.py --quick

# 只运行规范混沌时间线
python3 -m io_uring_buffer_ring_validator campaign --trace artifacts/trace.jsonl

# 查看 SLO 比值
python3 -m io_uring_buffer_ring_validator benchmark

# 运行朴素缺陷对照
python3 -m io_uring_buffer_ring_validator naive-control
```

环境要求 Python 3.10+；开发验证环境为 Python 3.14.4，无需安装第三方依赖、pytest、Docker、网络或真实 io_uring 权限。

## 最近一次本机验收

`./run_checks.sh` 退出码为 0：

- `22/22` 个 unittest 通过。
- `8/8` 个验收门禁通过。
- 规范混沌剧本 `82/82` 项检查通过，trace 写入 268 行事件（返回计数含关闭事件为 269）。
- ring 回绕矩阵 3 个 profile 共 `555` 项检查通过，覆盖固定取消、随机取消和高取消率。
- 内存压力 `15/15` 项检查通过，并精确验证 active request、SQ ring、cancellation record、registered buffer 四类硬上限。
- 真实线程压力标准档执行 `1440` 个操作（8 worker × 180），零协议违规、零孤儿 CQE、零身份错配、退出后 ring 槽位为 0。
- 朴素对照稳定复现 6 类病理；R1 调用方实际收到 payload request id `2`，R3 丢失终态，R1 因回绕旧槽被重复终止。
- 标准 SLO 模型吞吐比约 `0.9999`（门限 `>= 0.75`），P99 比值约 `1.0667`（门限 `<= 1.15`）。
- 规范剧本估算内存约 `91 KB`（4 MiB 预算）；标准线程压力峰值约 `2.89 MB`（32 MiB 预算），所有高水位均不超过配置上限。

性能数字是同一确定性请求流上的配对队列模型，用来回归协议开销和故障窗口成本；它不替代真实 `io_uring`、存储设备和多核压测。接入生产时，应把固定服务步长替换为真实提交、完成、取消和缓冲复制延迟，并保留同一组身份、生命周期和内存门禁。

## 编程接口示例

```python
from io_uring_buffer_ring_validator import SafeIoUring, Limits
from io_uring_buffer_ring_validator.kernel import complete_read_sqe

runtime = SafeIoUring(Limits())
handle = runtime.submit_read("worker-1", length=256)

sqe = runtime.pop_sqe()
complete_read_sqe(runtime, sqe)
result = handle.wait(timeout=2.0)

if result.ok:
    print(result.request_id, result.bid, result.buffer_incarnation, len(result.data))
else:
    print(result.status, result.reason)

runtime.close()
```

取消与晚到事件的用法：

```python
handle = runtime.submit_read("worker-1", length=256)
sqe = runtime.pop_sqe()
handle.cancel("shutdown-or-timeout")

# 即使内核模型随后才产生成功 CQE，安全运行时也会丢弃业务数据，
# 并在该 CQE 被消费后才释放 bid/incarnation lease。
complete_read_sqe(runtime, sqe)
runtime.drain_cq()
```

## 映射到真实 io_uring

1. `user_data` 不要只放可复用的 SQ 槽号或 `bid`；应编码全局唯一 request/token 与代次，或在用户态维护不可复用的请求身份。
2. 使用 `IORING_REGISTER_PBUF_RING` 时，将 CQE 的 buffer ID 与提交时建立的 lease/incarnation 对账；`IORING_CQE_F_BUFFER` 只说明内核选择了哪个 `bid`，不能单独证明请求身份。
3. 缓冲区重新加入 buffer ring 前，必须确认对应 READ 的目标 CQE 已被消费；取消后若存在晚到 CQE 窗口，应保持 `DRAINING` 引用计数。
4. SQ/CQ 的 head/tail 发布需要遵循内核共享内存的内存序；本仓库用锁和“先写槽、再推进序号”的模型表达同一发布边界。
5. 取消应按幂等终态处理：取消调用、`-ECANCELED` CQE 和晚到成功 CQE 可能以任意顺序到达；每个业务请求只向调用方提交一次有效终态。
6. worker 退出前应取消或转移其请求所有权；进程退出前应停止提交、排空/取消在途请求并释放或解除注册 buffer ring，避免逻辑槽位和缓冲区引用永久残留。
7. 对 SQ/CQ 深度、在途请求、取消记录、注册缓冲区和 trace/审计记录设置条目与字节双上限；溢出应背压或显式失败，不能无限增长。

## 验收报告

完整机器可读报告位于 `artifacts/io-uring-buffer-ring-report.json`，摘要位于 `artifacts/acceptance-summary.json`。报告中的每个场景都包含独立 `checks`；任何门禁失败时 CLI 和 `validate.py` 均返回非零退出码。
