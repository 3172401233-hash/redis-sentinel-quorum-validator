# Redis Sentinel Quorum Validator

纯 Python 标准库实现的 **Redis Sentinel 选主一致性、failover epoch 围栏、旧主封禁、复制偏移/Client Tracking 收敛、幂等重试和有界内存验证器**。它用确定性虚拟时钟复现题面中的脑裂事故，并由独立审计器、72 项验收门禁、29 个 unittest 和 8 类内存溢出压力测试证明安全平面满足全部硬性指标。

本项目不连接真实 Redis、不发送网络报文、不启动 Docker，也不依赖第三方包。Sentinel、master、replica、client、tracking、复制日志、偏移表、客户端映射和等待请求都在进程内显式建模；开发验证环境为 Python 3.14.4，代码要求 Python 3.10+。

## 一分钟运行

```bash
# 编译、29 个单元测试、72 项验收门禁和内存压力
./run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -v

# 运行完整验收，写入 artifacts/ 下报告、摘要和 JSONL trace
python3 run_validator.py acceptance

# 也可以按包模块方式运行
python3 -m redis_sentinel_quorum_validator acceptance

# 回放 canonical 场景并输出结构化结果
python3 run_validator.py run \
  --report /tmp/redis-sentinel-report.json \
  --trace /tmp/redis-sentinel-trace.jsonl

# 单独运行四类状态的条目/字节硬上限压力
python3 run_validator.py pressure --output artifacts/memory-pressure-report.json

# 查看故意不安全的朴素对照平面复现的 12 类病理
python3 run_validator.py naive
```

最近一次确定性运行结果：

- `29/29` 个 unittest 通过。
- 完整验收 `72/72` 个门禁通过，总体判定 `PASS`。
- 故障切换耗时 `1600 ms`，门禁上限 `3000 ms`。
- 32 个客户端的最大重新绑定耗时 `4800 ms`，门禁上限 `5000 ms`。
- 已确认写入丢失数 `0`；唯一关键写 `req-redis-81978` 以原 offset `1001` 对账到新主。
- 独立审计违规数 `0`；朴素缺陷对照稳定复现 `12` 类目标病理。
- Canonical 主场景 43 个有界容器的峰值均未超过条目/字节上限，容量拒绝数为 `0`。
- 压力场景精确触发 Sentinel 状态、复制偏移、客户端映射、等待请求各自的条目上限和字节上限，共 `8` 个拒绝资源。
- 未受影响的 `billing` 集群完成 `180` 个请求（45 写、135 读），失败 `0`，主从 offset 均为 `545`，epoch 始终为 `1`。

这些时间是场景内确定性虚拟时间，用于验证协议顺序和截止时间门禁；不替代真实 Redis/Sentinel 的网络、磁盘和调度压测。

## 题面事故与安全根因

Canonical 场景包含一个故障复制组 `order` 和一个保持正常的 `billing` 组：

| 对象 | 模拟值 |
| --- | --- |
| 旧 master | `old-master-a`，`10.0.0.1:6379`，初始 offset `1000` |
| 提升候选/新 master | `replica-new-b`，`10.0.0.2:6379`，初始 offset `1000` |
| 延迟副本 | `replica-lag-c`，`10.0.0.3:6379`，初始 offset `998` |
| Sentinel | `sentinel-1/2/3`，本地 config epoch 分别为 `3/4/5`，客观下线 quorum=`2` |
| 关键已确认写 | `req-redis-81978`，`order:81978=confirmed`，旧主 offset `1001` |
| 关键客户端 | `client-81978`，另有 31 个收敛客户端 |
| 未受影响集群 | `billing-master-d` → `billing-replica-e`，45 个写后 offset `545` |

`redis_sentinel_quorum_validator/naive.py` 故意实现旧行为：信任互相冲突的本地 config epoch、恢复过期 SDOWN、单 Sentinel 宣布 ODOWN、不围栏旧主、不做确认写对账、跨 epoch 重试无幂等、同一副本被提升两次、旧 offset 回退、tracking 不重置。

安全平面 `cluster.py` 则实现单一 epoch 权威、新鲜 SDOWN/quorum ODOWN、提升前门禁、旧主 fence、确认写对账、跨 epoch 幂等重试、客户端 mapping/tracking 重置和全量独立审计。

## 安全协议时间线

所有时间均为场景内整数毫秒。

| 时间 | 事件 | 安全平面行为 |
| ---: | --- | --- |
| 900 | 关键写在旧主提交并确认 | 分配 offset `1001`；候选仍停在 `1000`，形成待对账缺口 |
| 1000 | 旧主网络分区 | 隔离 Sentinel/复制平面；旧主暂不能影响控制面结论 |
| 1020 | Sentinel 探针超时 | 记录新鲜探测失败 |
| 1520 | 三个 Sentinel 形成新鲜 SDOWN | `sentinel-2` 尝试恢复 `400ms` 记录、`800ms` 过期的 SDOWN，被硬拒绝 |
| 1600 | `sentinel-1/2` 投出 ODOWN | 满足 `2/3` quorum；`sentinel-3` 随后投票不改变唯一结论 |
| 1700 | EpochAuthority 提交唯一决策 | 本地分歧 epoch `[3,4,5]` 被归一为全局唯一 `failover_epoch=6`，决策 `FO-81978-E6` |
| 1700 | 向旧主发送 epoch 6 fence | 分区期间消息排队，不产生冲突结论 |
| 1900–1920 | 旧主网络恢复并收到 fence | 旧主进入 `fenced_old_master`，`writable=false`，offset 保持 `1001`，不重置 |
| 2000 | 导出旧主复制日志 | 证明关键写 `offset=1001` 只存在于旧主日志 |
| 2200 | 对账确认写 | 以原 request/key/value/offset 将 `req-redis-81978` 恰好导入 `replica-new-b`；第二次对账为空操作 |
| 2600 | 通过提升门禁并提升 `replica-new-b` | 前置条件包含 quorum、旧主已 fence、确认写齐全、提升前零可写 master；RTO=`2600-1000=1600ms` |
| 2700 | 发布唯一 Sentinel config | 三个 Sentinel 全部写入 epoch 6、同一新主地址和同一 decision id |
| 2800 | 过期的 epoch 7 重复提升请求 | 被识别为同一决策的重复操作，`promotion_count` 仍为 `1` |
| 2900 | 三个 Sentinel 回答客户端 | 全部返回 `(epoch=6, replica-new-b, 10.0.0.2:6379)` |
| 3100 | 旧客户端向缓存旧地址重试 | 旧主返回 `OLD_MASTER_FENCED`，不追加日志、不移动 offset |
| 3400 | 关键客户端验证 quorum config 并重绑 | mapping 切换到新主；tracking 重置到 epoch 6 和 offset `1001` |
| 3500 | 同一 request id 重试新主 | 命中对账后的幂等记录，返回 `DEDUPED offset=1001`，不产生第二个主库结果 |
| 3600–5800 | 其余 31 个客户端分批收敛 | 最慢客户端在 `5800ms` 重绑；相对故障时刻最大 `4800ms` |
| 4000–4760 | 新主处理 20 个后续写 | offset 从 `1001` 推进到 `1021`，tracking 水位同步 |
| 5200–5900 | 延迟副本和旧主追平 | `replica-lag-c` 与旧主最终 offset 均为 `1021`；旧主以 replica 身份重新加入，未恢复写权限 |
| 6000 | 最终读和 billing 负载完成 | 新主返回 `order:81978=confirmed`；billing 组零失败且 epoch 不变 |

## 关键不变量

独立审计器 `InvariantMonitor` 直接检查运行后状态，而不是读取控制器的成功标志：

- `order` 组最终恰好有一个 `role=master && writable=true` 的节点：`replica-new-b`。
- EpochAuthority 只有一个已提交决策；所有 master、replica、客户端和 tracking session 的当前 epoch 都是 `6`。
- 三个 Sentinel 的最后配置和最终回答在 `(epoch, master_id, address, decision_id)` 上完全一致。
- 过期 SDOWN 恢复被拒绝；ODOWN 必须有新鲜证据和至少 `quorum=2` 的相同目标投票。
- 同一副本只提升一次；携带更高本地 epoch 的重复提升被幂等折叠。
- 旧主恢复后所有写/重试均被 fence 拒绝；其 offset 没有回退或重置，并最终作为只读副本追平。
- 客户端确认的 `req-redis-81978` 在唯一新主的日志、幂等表和 KV 中各有一份等价记录；重试只返回原结果。
- 32 个客户端映射和 32 个 tracking session 全部绑定到唯一新主；tracking offset 与新主 head offset 一致。
- 所有有界容器的峰值条目数和峰值字节数均不超过配置上限；Canonical 拒绝数为零。
- `billing` 未受影响集群保持单主、epoch 1、主从 offset 相等且请求零失败。

## 内存硬上限

`BoundedMap` 同时限制条目数和确定性估算字节数；`BoundedQueue` 同时限制深度和字节数。超限时抛出 `CapacityExceeded`，增加 `rejections` 并由压力测试验证，不会静默无限增长。

Canonical 主场景的代表性峰值：

| 状态 | 峰值条目/上限 | 峰值字节/上限 | 拒绝 |
| --- | ---: | ---: | ---: |
| `order:client_mappings` | 32/256 | 55,785/262,144 | 0 |
| `order:tracking_sessions` | 32/256 | 36,713/262,144 | 0 |
| `order:tracking_key_versions` | 256/4096 | 230,192/262,144 | 0 |
| `order:pending_requests` | 1/128 | 1,020/65,536 | 0 |
| `order:replication_offsets` | 3/256 | 3,588/131,072 | 0 |
| `order:offset_events` | 27/4096 | 30,305/524,288 | 0 |
| `order:replica-new-b:replication_log` | 21/4096 | 27,592/1,048,576 | 0 |
| 每个 Sentinel 的 `sdown/odown/configs/answers` | 1/各自上限 | 远低于上限 | 0 |

`python3 run_validator.py pressure` 用极小上限真实触发 8 个资源：四类状态的条目溢出，以及四类状态的单条字节溢出。

## 编程接口

```python
from redis_sentinel_quorum_validator import run_acceptance, run_canonical, run_memory_pressure

result = run_canonical()
assert result["ok"]
assert not result["violations"]
assert result["recovery_time_ms"] <= 3_000
assert result["client_rebind_max_ms"] <= 5_000

report = run_acceptance(
    output_path="artifacts/redis-sentinel-quorum-report.json",
    summary_path="artifacts/acceptance-summary.json",
    trace_path="artifacts/redis-sentinel-trace.jsonl",
)
assert report["ok"]

pressure = run_memory_pressure()
assert pressure["cap_reproduction_ok"]
```

也可以直接构造低层模型：

```python
from redis_sentinel_quorum_validator.cluster import SafeSentinelSystem
from redis_sentinel_quorum_validator.verifier import InvariantMonitor

system = SafeSentinelSystem()
system.run_canonical_timeline()
assert InvariantMonitor(system).verify() == []
```

## 模块结构

```text
redis_sentinel_quorum_validator/
  bounded.py      # BoundedMap/BoundedQueue/TraceRecorder 与字节估算
  errors.py       # CapacityExceeded、epoch/offset/quorum 协议错误
  hashing.py      # 规范化 JSON、稳定 ID 和确定性随机
  metrics.py      # 百分位等统计
  model.py        # EpochAuthority、FailoverDecision、RedisNode、SentinelNode、Client、Tracking
  scenario.py     # Canonical 默认参数与 JSON 场景加载
  cluster.py      # SafeSentinelSystem 安全时间线和 BillingCluster 对照集群
  naive.py        # 故意不安全的 Sentinel 旧行为与 12 类病理
  verifier.py     # 独立 InvariantMonitor
  pressure.py     # 四类状态的条目/字节上限压力
  engine.py       # Canonical 执行、审计和结果组装
  acceptance.py   # 72 项门禁、报告和 summary 落盘
  cli.py          # acceptance/run/pressure/naive 命令
scenarios/
  canonical_redis_sentinel.json
  memory_pressure.json
tests/            # 29 个 unittest
run_validator.py  # 根入口
run_checks.sh     # 编译 + 测试 + 验收 + 压力
```

## 真实 Redis/Sentinel 落地边界

该验证器证明协议和门禁逻辑，但真实 Redis 异步复制仍有分布式事实：若客户端已 ACK 的写只存在于故障旧主且从未复制到任何候选，纯提升副本不能凭空恢复它。生产实现应组合：

- Sentinel 使用持久化、单调的 `config_epoch/failover_epoch` 和多数派客观下线结论，拒绝本地过期 SDOWN 与低 epoch 配置。
- 提升前检查 replica priority、复制偏移、runid、复制延迟和已确认写水位；必要时在 3 秒预算内 fence 并恢复旧主，导出缺失日志后按原请求/偏移对账，再开放新主写。
- 旧主恢复后先进入只读/fenced 状态，拒绝旧 epoch 写，禁止重置复制偏移；只有完成 epoch 切换和复制追平后才能作为 replica 重新加入。
- 客户端携带持久幂等键和连接 epoch；收到 `+switch-master` 或 Sentinel 唯一配置后重新绑定，重试命中新主幂等表并返回原结果。
- Client Tracking 随 failover epoch 重置并使旧 key version 失效；tracking 水位必须与新主复制偏移收敛后再接受写完读。
- 对 Sentinel 状态、复制偏移历史、客户端映射、等待请求、tracking key、幂等记录和复制日志设置条目/字节/磁盘上限与背压指标。
- 将本仓库的虚拟毫秒替换为真实探测、Sentinel 投票、`SLAVEOF NO ONE`、配置发布、客户端重连和复制追平耗时，并加入真实网络分区、进程重启、Sentinel 重启和内存洪水注入。
