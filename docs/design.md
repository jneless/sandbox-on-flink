# sandbox-on-flink 设计文档

用 Apache Flink 运行 agent benchmark，并把 ATIF 轨迹直接写入数据湖。用户只写一份 YAML。

- 状态：草案 v0.2（2026-12-03），附本地 PoC（第 13 节）
- 基线版本：Flink 2.3、Harbor task 格式 1.4、ATIF v1.8、Lance Java SDK 15.0
- 文中的关键论断标注了来源：**[文档]** 表示已对照官方文档核实，**[PoC]** 表示本地 PoC 已验证，**[推断]** 表示根据机制推导、尚未验证，**[未核实]** 表示没有找到文档依据。

## 1. 背景与目标

### 1.1 要解决的问题

Harbor 这类 agent 评测框架在大规模运行时有五个问题：

1. 框架本身是单机进程，存在单点。
2. 日志和 ATIF 轨迹都要经过框架进程中转。
3. 任务环境和数据加工需要的 GPU（非推理用）要用户自己用 K8s 管理。
4. 沙箱依赖外部调度服务，企业往往没有大规模沙箱的管理能力。
5. 每个沙箱依赖自行管理的存储服务。

### 1.2 目标

- **用户只关心两件事**：YAML 里描述评测什么，以及 ATIF 最终写到哪里。用户完全不感知 Flink、Kubernetes 和容器。
- **所有复杂工作在 Flink 平台内部完成**。平台方把调度、沙箱、采集整合起来，对外只暴露一个 YAML 服务。
- 保留 Harbor 的核心概念：task、trial、verify、ATIF。Harbor 格式的 task 目录不需要修改就能运行。
- 调度状态和结果不因任何单点故障丢失。

### 1.3 非目标

- 不重新定义轨迹格式，直接采用 ATIF v1.8。
- 不负责 LLM 推理服务本身。模型通过 HTTP 端点接入。
- 第一阶段不保证运行中的 trial 在故障后继续执行，只保证它会被重跑、结果不丢不重（见第 11 节）。
- 不修改 Flink 内核。需要上游改动的缺口在第 12 节单独列出，都有绕过方式。

### 1.4 术语

| 术语 | 含义 |
|---|---|
| trial | (task, agent, model, attempt) 的一次评测 |
| attempt | 用户要求的重复采样序号，属于评测矩阵的一维 |
| execution | 一个 trial 的一次实际运行。重试或故障恢复会产生新的 execution |
| run | 一份 YAML 的一次提交 |
| 资源类 | 沙箱规格相同的一组 trial，由平台定义 |
| 沙箱 | 运行一个 trial 的容器（多容器 task 为一组容器） |

## 2. 角色与边界

本设计把接口分成三层，每一层只看到自己需要的东西。

| 角色 | 负责什么 | 看得到什么 |
|---|---|---|
| benchmark 用户 | 写 YAML，读结果 | `benchmark.yaml`、提交和状态接口、sink 里的表 |
| Flink 平台方 | YAML 服务、编译、Flink 作业、沙箱运行时、平台配置 | 全部 |
| 容器团队 | K8s 集群、Kata RuntimeClass | 只有 Flink 的 JobManager 和 TaskManager pod |

边界的具体含义：

- **用户 YAML 里只能出现三类内容**：评测什么（task、agent、model、attempt）、写到哪里（sink）、少量运行意图（名字、并发上限、重试）。其他键一律被拒绝 **[PoC]**，所以平台细节不可能渗透进用户接口。
- **容器、资源、网络、镜像、Flink 参数全部属于平台配置**，在一份用户看不到的 `platform.yaml` 里。
- **Kata 只在 Flink 这一层被感知**。TaskManager 已经运行在 Kata 之上：平台方在 TM 的 pod template 里指定 RuntimeClass，trial 的容器运行在 TM pod 内部。容器团队看到的只是普通的 Flink pod，不需要为 agent 评测提供任何专门的沙箱服务。

## 3. 关键设计决策

| # | 决策 | 理由 |
|---|---|---|
| D1 | 用户接口是一份 YAML 加一个提交服务；平台细节放在独立的平台配置里 | 第 2 节的边界 |
| D2 | 一个 trial 是一个 FLIP-27 source split，运行 trial 就是"读取"这个 split | 调度器（SplitEnumerator）在 JM 上，天然有按需派发、失败回收、状态进 checkpoint 的能力 **[PoC]** |
| D3 | 一个 slot 同时只运行一个沙箱 | slot 的资源规格就是沙箱的资源预算，资源记账完全交给 Flink |
| D4 | TM pod 是 Kata 微虚机，trial 容器运行在 TM pod 内部 | slot 不是隔离边界，且每个 task 自带镜像；TM 已基于 Kata，对宿主节点的隔离由虚机边界保证 |
| D5 | 执行链路只用 forward 连接，source 和 sink 链在一起 | 每条并行链是独立的 failover region，局部故障只影响一个 trial **[PoC]** |
| D6 | sink 没有全局 committer 时用单作业；有全局 committer 时拆成执行和入湖两个作业 | Lance 的并发 append 不冲突，可以每条链各自提交 **[PoC]**；Paimon 和 Iceberg 的全局 committer 会把所有链连成一个 region |
| D7 | trial 内部的失败是数据，不是异常 | 避免一个 trial 的问题触发 Flink 的故障恢复 **[PoC]** |
| D8 | 至少执行一次，按 `execution_id` 记录全部运行，查询时取最新 | trial 不可能精确一次执行，但结果可以做到不丢不重 |
| D9 | 资源类由平台定义，task 按 `task.toml` 声明的资源自动归类 | Flink 的资源绑定在作业图上，不能按记录动态变化；用户不应该关心 slot |
| D10 | trial 的执行逻辑（driver）和 agent 适配是平台侧的扩展点 | PoC 实现了不依赖 Harbor 的 driver；需要更多 agent 时可以接入 Harbor 的适配（Apache-2.0 **[文档]**） |

## 4. 概念映射

| Harbor | 本设计 |
|---|---|
| Task（`instruction.md`、`task.toml`、`environment/`、`tests/`） | 原样读取，`task.toml` 字段映射为 trial 规格 **[PoC]** |
| Trial | 一个 source split |
| Job | 一次 run，对应一个执行作业 |
| Orchestrator（`n_concurrent_trials`） | TrialEnumerator 加上 source 的并行度 |
| Environment 后端 | TM 内的沙箱运行时 |
| Agent | driver 内的 agent 适配 |
| Verifier | trial 生命周期中的 verify 阶段，默认与 agent 在同一个沙箱内 |
| `jobs/` 目录、`harbor view` | sink 里的表，用 SQL 或 BI 查询 |
| 重试配置（`retry.*`） | YAML 的 `pipeline.retry`，由 Enumerator 执行 |

## 5. 总体架构

```
   用户                         Flink 平台                              容器团队
 ---------      ---------------------------------------------      ---------------
 benchmark.yaml
     |
     v
 +-----------+   校验、编译（合并 platform.yaml）、提交
 | YAML 服务 | ---------------------------------------+
 +-----------+                                        |
     ^  状态                                          v
     |          +--------------- 执行作业（每个 run 一个）---------------+
     |          |  JobManager（HA）                                      |     K8s
     |          |    TrialEnumerator：队列 / 重试 / 并发组 / 镜像亲和     |     只看到
     |          |                                                        |     JM、TM pod
     |          |  TaskManager pod（Kata 微虚机，按需申请）               |
     |          |    slot:  TrialReader --forward--> Sink                |
     |          |               |  启动、监控、收集                       |
     |          |               v                                        |
     |          |    pod 内的容器运行时:  [task 容器: agent, 然后 verifier] |
     |          +---------------|----------------------------|-----------+
     |                          | 大文件                      | 结果、轨迹步骤、事件
     |                          v                            v
     |                      对象存储                 Lance / Paimon / Iceberg
     +---------------------------------------------------- 用户直接查询
```

五个问题的对应关系：

| 问题 | 由谁解决 |
|---|---|
| 单点 | JM HA 加 checkpoint：队列和结果都可恢复。YAML 服务无状态，可以多副本 |
| 数据中转 | 小记录走 Flink 数据流直接入湖，大文件由 TM 直接写对象存储，没有中心进程 |
| GPU 管理 | Flink 外部资源框架向 K8s 申请 GPU，按资源类隔离到不同的 TM 规格 |
| 沙箱管理 | TM pod 内的容器运行时；K8s 层面只有 Flink 的 pod |
| 沙箱存储 | 沙箱工作目录用 TM 的本地临时盘，trial 结束即上传并销毁 |

## 6. 用户接口

### 6.1 YAML

下面是 PoC 实际运行的 YAML（`examples/benchmark.yaml`，去掉了注释），也是用户需要写的全部内容。

```yaml
benchmark:
  tasks:
    - path: tasks                # Harbor 格式的 task 目录
  agents:
    - name: mini
      model: mock-good
      endpoint: http://sof-mock-llm:8000/v1
    - name: mini
      model: mock-sloppy
      endpoint: http://sof-mock-llm:8000/v1
    - name: mini
      model: mock-flaky
      endpoint: http://sof-mock-llm:8000/v1
  attempts: 1

sink:
  type: lance
  path: ~/Desktop/agent-eval-lance

pipeline:
  name: poc-demo
  max-concurrency: 3
  retry:
    max: 1
    on: [RATE_LIMITED, ENV_ERROR]
```

结构参照 Flink CDC 的 pipeline YAML：`benchmark` 对应它的 `source`，`sink` 和 `pipeline` 含义相同。

### 6.2 字段

| 段 | 字段 | 必填 | 说明 |
|---|---|---|---|
| `benchmark` | `tasks[].path` | 是 | Harbor 格式的 task 目录，或包含多个 task 的目录。生产环境还支持 `dataset`（registry）和 `table`（湖表） |
| | `agents[]` | 是 | `name`、`model`、`endpoint`。`endpoint` 是 OpenAI 兼容的模型地址 |
| | `attempts` | 否 | 每个 (task, agent, model) 组合重复几次，默认 1 |
| `sink` | `type` | 是 | PoC 支持 `lance`；设计上还有 `paimon`、`iceberg` |
| | `path` | 是 | 轨迹写入的位置 |
| `pipeline` | `name` | 否 | run 的名字前缀 |
| | `max-concurrency` | 否 | 同时运行的 trial 上限。平台有自己的上限，取两者较小值 |
| | `retry.max`、`retry.on` | 否 | 哪些终态重试、最多几次。默认不重试 |

设计上保留但 PoC 没有实现的用户字段：`benchmark.tasks[].filter`（按 task 元数据筛选）、`verify.judges`（只读轨迹的评分）。

### 6.3 YAML 服务

| 接口 | 作用 |
|---|---|
| `POST /v1/runs`，请求体是 YAML | 校验、编译、提交，返回 `run_id`、trial 数、并发数、sink 位置 |
| `GET /v1/runs/{run_id}` | 状态：`RUNNING`、`FINISHED`、`FAILED`、`CANCELED`，以及各终态的 execution 数 |
| `GET /v1/runs` | 列出 run |
| `DELETE /v1/runs/{run_id}` | 取消（PoC 没有实现） |

服务的性质：

- **无状态**。run 的状态来自两处：作业状态来自 Flink，进度来自 sink 里的表。服务重启或多副本都不丢信息。（PoC 的服务把 run 列表放在内存里，生产环境改为查询 Flink Kubernetes Operator 的资源。）
- **返回给用户的状态里没有 Flink 的概念**，只有一个粗粒度的状态和按终态统计的数量。
- 命令行 `sof run benchmark.yaml` 是同一套逻辑的另一个入口。

### 6.4 校验

提交时立即校验，错误信息面向用户：

- 未知的键被拒绝，并提示该位置允许哪些键 **[PoC]**。
- task 目录不存在、缺少 `instruction.md` 或 `tests/test.sh`、task 重名、agent 和 model 组合重复，都在提交时报错 **[PoC]**。
- 平台不可用（例如容器运行时没有就绪）时提交直接失败，不会启动一个注定失败的作业 **[PoC]**。

## 7. 平台配置与编译

### 7.1 平台配置

平台方维护一份 `platform.yaml`，用户看不到。PoC 的版本：

```yaml
sandbox:
  runtime: docker
  network: sof-poc
  default-image: python:3.12-slim
  default-cpus: 1.0
  default-memory-mb: 1024
  max-cpus: 2.0
  max-memory-mb: 4096

flink:
  max-parallelism: 4
  checkpoint-interval-ms: 5000
```

生产环境的平台配置还包括：

| 配置项 | 内容 |
|---|---|
| 资源类 | 每类的沙箱规格、TM 规格、并发上限（见 7.3） |
| TM pod template | Kata RuntimeClass、临时存储、镜像缓存卷 |
| 网络 | 出口策略、镜像仓库和镜像站 |
| LLM 网关 | 地址、凭据签发方式 |
| 租户配额 | 每个用户或团队的并发上限和预算 |
| sink 白名单 | 用户可以写入哪些位置，用什么凭据 |
| Flink 参数 | checkpoint、重启策略、HA |

### 7.2 编译规则

编译器沿用 Flink CDC 的做法：YAML 解析成定义对象，再由 composer 翻译成 DataStream 作业。

1. 加载 task 元数据，展开 `tasks × agents × attempts` 得到 trial 列表。
2. 每个 task 按声明的资源归入一个资源类；超过平台上限的按上限执行（或按平台策略拒绝）。
3. 按 TM 规格把资源类分组：纯 CPU 的类合并为一个执行作业，每个 GPU 类各一个执行作业。
4. 每个资源类生成一条 `TrialSource -> Sink` 链，并行度为 `min(平台上限, 用户的 max-concurrency, trial 数)`。
5. 在 sink 位置创建尚不存在的表。
6. 以 Application Mode 通过 Flink Kubernetes Operator 提交。

PoC 实现了第 1、4、5 步和第 2 步的上限处理，资源类只有一个，作业提交到进程内的 MiniCluster。

### 7.3 资源类与 slot

资源类是平台概念。用户只在 `task.toml` 里声明 task 需要的资源（Harbor 本来就有这些字段），平台决定它落在哪一类。

每个资源类对应一个 SlotSharingGroup，声明细粒度资源：

| slot 资源项 | 取值 | 说明 |
|---|---|---|
| CPU | 资源类的沙箱 CPU | Flink 只做记账，实际限额由容器运行时的 cgroup 执行 |
| task heap | 固定小值（约 256 MB） | Reader 自身用 |
| task off-heap | 资源类的沙箱内存 | 这部分会计入 pod 的内存申请，但 JVM 不会占用，留给 trial 容器 **[推断]** |
| 外部资源 `gpu` | 资源类的 GPU 数 | 通过外部资源框架映射到 `nvidia.com/gpu` **[文档]** |

约束和处理方式：

- Flink 2.3 的细粒度资源管理仍是 MVP 特性，只支持 DataStream API **[文档]**。本设计只用 DataStream。
- 原生 K8s 下同一集群的 TM 规格完全相同，GPU 数量按每个 TM 配置 **[文档]**。因此 TM 规格不同的资源类部署为不同的执行作业，由编译器自动拆分。
- 带资源规格的 slot 不支持弹性伸缩 **[文档]**。benchmark 是有界作业，编译时就知道 trial 总数，并行度直接确定。trial 跑完后 subtask 结束，空闲的 TM 按超时自动释放。

PoC 没有使用细粒度资源管理：MiniCluster 里 slot 没有资源规格，沙箱限额直接由 Docker 的 `--cpus` 和 `--memory` 执行。

## 8. 执行作业

### 8.1 Trial 即 split

选择把执行并入 SourceReader，而不是用 "source 加 Async I/O 算子"，原因有三个：

- Reader 和 Enumerator 之间有原生的事件通道，Enumerator 能知道每个 trial 的结果，全局调度（重试、并发组）才做得了。
- Reader 可以在 trial 运行期间持续吐出记录；`AsyncFunction` 只能在结束时一次性返回。
- 在途的 split 由 FLIP-27 框架负责进 checkpoint 和回收，不需要自己实现。

```java
class TrialSplit implements SourceSplit {
    TrialSpec spec;      // task 引用、镜像、agent、model、超时、资源
    int retriesUsed;     // 已消耗的应用层重试次数
}
```

代价是 trial 列表只能在提交时确定或由 Enumerator 自己加载，不能来自上游算子。如果将来需要让 trial 请求从 Kafka 这类流式数据源持续流入，再提供一个算子形态的绑定。

### 8.2 TrialEnumerator

Enumerator 运行在 JM 上，是整个 run 的调度器。

- **按需派发**：Reader 空闲时请求 split，Enumerator 才派发。运行时长差异很大的 trial 不会造成某些 subtask 排长队、另一些空闲 **[PoC]**。
- **重试**：Reader 上报每个 trial 的终态，事件里带着 split 本身。可重试的终态重新入队，每次重试是一个新的 execution **[PoC]**。
- **结束条件**：队列为空且所有 Reader 都空闲时，通知 Reader 没有更多 split **[PoC]**。Enumerator 不跟踪"哪些 trial 正在运行"，那部分信息在 Reader 的 checkpoint 状态里。这样从 checkpoint 恢复后不会出现两边状态不一致。
- **故障回收**：Reader 失败时，它在上一次 checkpoint 之后拿到的 split 回到队列头部。

Enumerator 的状态（待派发队列、是否已结束）随 checkpoint 持久化。

设计上还有两项 PoC 没有实现：

- **并发组**：例如限制同一模型端点的并发 trial 数，额度有空余时才派发。作用范围是单个 source；跨资源类的限流由 LLM 网关负责。
- **镜像亲和**：Reader 上报所在 TM 已缓存的镜像，Enumerator 优先把同镜像的 trial 派给它。

PoC 在提交时把矩阵全部展开后交给 Enumerator。trial 数达到百万级时应改为在 Enumerator 里惰性展开，状态里只保存游标。

### 8.3 TrialReader

- 每个 Reader 同时只持有一个 split（决策 D3）。trial 在工作线程里运行，产出的记录进入队列，由 task 线程非阻塞地发往下游 **[PoC]**。
- 一个 trial 在它的结果记录发往下游之后才算完成。因此一次 checkpoint 要么包含这个 split（恢复后重跑），要么包含这个 trial 的全部输出，不会出现输出了一半而 split 已经不在状态里的情况。
- 恢复后 Reader 发现手里有 split，就以新的 `execution_id` 重新运行。运行前先清理这个 trial 遗留的沙箱（按容器标签识别）。
- Reader 不抛出 trial 层面的异常。只有自身逻辑错误或下游 sink 失败才会让 task 失败。

### 8.4 Trial 生命周期

```
ENV_STARTING -> AGENT_SETUP -> AGENT_RUNNING -> VERIFYING -> UPLOADING -> 终态
```

| 阶段 | 动作 |
|---|---|
| ENV_STARTING | 准备镜像（拉取或构建），按资源预算启动 task 容器 |
| AGENT_SETUP | 安装或拷入 agent，注入本次 trial 的模型地址和凭据 |
| AGENT_RUNNING | 运行 agent，受 `agent.timeout_sec` 限制 |
| VERIFYING | agent 结束后才把 `tests/` 拷进沙箱，运行 `tests/test.sh`，读取 `/logs/verifier/reward.json` 或 `reward.txt` **[文档]** |
| UPLOADING | 把 `/logs`（含 `trajectory.json`）取出，销毁沙箱 |

每进入一个阶段发出一条事件记录，所以 trial 运行期间就有数据流出 **[PoC]**。

终态和默认的重试策略：

| 终态 | 含义 | 默认是否重试 |
|---|---|---|
| COMPLETED | 走完全流程，有 reward | 否 |
| AGENT_TIMEOUT | agent 超时，仍然执行 verify | 否，这是有效结果 |
| AGENT_ERROR | agent 进程异常退出，仍然执行 verify | 否 |
| VERIFIER_ERROR | verifier 没有产出 reward | 否 |
| ENV_ERROR | 镜像准备失败、沙箱启动失败、agent 无法安装 | 是 |
| RATE_LIMITED | 模型端点限流导致 agent 无法进行 | 是 |

被故障恢复打断的 execution 没有终态，也不会写出结果行。它对应的 trial 会自动重跑，不计入重试次数。

verify 默认必须和 agent 在同一个沙箱里执行，因为测试检查的是容器的最终状态。所以 run 和 verify 逻辑上是两个阶段，物理上是同一个 slot 里的连续两步。只读轨迹的评分（例如 LLM 评审）应该做成下游的独立算子。

### 8.5 拓扑

每个资源类编译成一条链：

```
TrialSource  --forward-->  Sink writer  --forward-->  Sink committer
三者并行度相同，都等于并发 trial 数
```

- 整条链没有任何 shuffle，三个算子链成一个 task。每个并行 subtask 自成一个 failover region **[PoC]**：并行度为 3 时 Flink 建了 3 个 pipelined region，其中一条链失败时只重启了 1 个 task（见 13.3）。Flink 文档对 region 的定义是"通过 pipelined 数据交换相互通信的一组 task" **[文档]**，纯 forward 的并行链之间没有数据交换。
- 这要求 sink 没有全局 committer。Lance 满足（见 10.2）。

## 9. 沙箱运行时

### 9.1 TM pod 结构

```
TM pod（Kata 微虚机）
├─ taskmanager 容器：TM JVM、driver、容器运行时
├─ trial 容器：由 pod 内的容器运行时启动，每个 slot 一个
└─ 临时卷：镜像层缓存、trial 工作目录
```

- 所有 TM 仍然共用一个 pod template 和一个镜像，符合 Flink 原生 K8s 的模型 **[文档]**。task 自己的镜像由 pod 内的容器运行时拉取和运行。
- 隔离分两层：trial 对宿主节点和其他 pod 是虚机边界（Kata 提供）；同一个 TM pod 内的 trial 之间、trial 和 TM JVM 之间是容器边界。
- 如果某类 task 需要 trial 之间也是虚机边界，平台可以把该资源类配置成每个 TM 一个 slot，代价是每个 trial 多一个 JVM 的开销。

在 Kata pod 内运行容器运行时需要容器团队确认几件事，见第 15 节。

### 9.2 运行时接口

运行时是平台侧的扩展点，接口只有七个方法 **[PoC]**：

```java
interface SandboxRuntime {
    String ensureImage(TrialSpec spec);                 // 拉取或构建
    String start(String name, String image, double cpus, int memoryMb, Map<String, String> labels);
    Exec.Result exec(String sandbox, List<String> command, Map<String, String> env, String workdir, int timeoutSec);
    void copyIn(String sandbox, Path hostPath, String sandboxPath);
    void copyOut(String sandbox, String sandboxPath, Path hostDir);
    void remove(String sandbox);
    void removeByLabel(String label);                   // 清理遗留沙箱
}
```

PoC 的实现是 `DockerSandboxRuntime`，通过 docker 命令行操作本机的 Docker。生产环境的实现对着 TM pod 内的容器运行时做同样的调用，上层代码不变。

### 9.3 资源限额

- 每个 trial 容器的 CPU 和内存限额由容器运行时强制执行（PoC 用 `--cpus` 和 `--memory` **[PoC]**）。Flink 只负责让各 slot 的总和不超过 TM pod 的规格。
- 命令超时在容器内部执行（`timeout`）。只杀掉容器外的客户端进程不会终止容器里的命令。
- 磁盘：task 的 `storage_mb` 对应 trial 工作目录的配额。Flink 的资源模型没有磁盘维度，pod 的临时存储按 `每 TM 的 slot 数 × 资源类的磁盘上限` 写入 pod template。
- 多容器 task（`environment/docker-compose.yaml` **[文档]**）整组容器共享一个 slot 的预算。PoC 不支持多容器 task。

### 9.4 网络与凭据隔离

- trial 容器接在 pod 内的独立网络上，出口规则按 `task.toml` 的 `network_mode` 和 `allowed_hosts` 生成。
- 默认禁止 trial 容器访问：TM 自身的端口、K8s API、云厂商的 metadata 服务、集群内其他 pod。
- trial 容器里不挂载任何 K8s ServiceAccount token、湖或对象存储的凭据。
- LLM 凭据不直接进入沙箱。平台部署 LLM 网关：每个 trial 拿到一个只对网关有效、带预算上限、trial 结束即失效的临时 key。网关同时承担全局限流、token 和费用计量，它的请求日志还可以作为与 agent 无关的第二份轨迹来源。

PoC 没有做网络隔离和凭据签发：trial 容器接在一个普通的 Docker 网络上，传给 agent 的是一个假的 key。

### 9.5 镜像

- task 声明了 `docker_image` 时直接拉取；只有 `environment/Dockerfile` 时现场构建，以 `environment/` 目录的内容哈希作为标签，同一个 task 只构建一次 **[PoC]**。
- 生产环境增加独立的预构建步骤：构建后推送到镜像仓库，TM 只拉取不构建。
- 每个 TM 有本地镜像缓存，配合 8.2 的镜像亲和调度。
- agent 的安装：PoC 把 agent 拷进容器。对需要安装依赖的 agent，每个 TM 把 agent 安装成只读目录、挂载进各个 trial 容器，避免每个 trial 重复安装。

### 9.6 GPU

本设计涉及的 GPU 有三种用途，处理方式不同：

| 用途 | 处理方式 |
|---|---|
| LLM 推理 | 不在本系统内，通过 HTTP 端点调用 |
| task 环境需要 GPU（仿真、渲染；`task.toml` 的 `gpus`、`gpu_types`） | GPU 资源类。slot 声明 `gpu`，容器运行时把设备透传给 trial 容器 |
| 轨迹的后处理需要 GPU（向量化、视频编码、打分模型） | 下游的普通算子，放在 GPU 的 SlotSharingGroup 里 |

Flink 的外部资源框架没有算子级的 GPU 隔离 **[文档]**。本设计由 TM 内的沙箱运行时维护设备号池，每个 slot 独占分配到的设备。

GPU 要先透传进 Kata 微虚机，再透传进 trial 容器，这条路径需要和容器团队一起验证（第 15 节）。PoC 只用 CPU。

### 9.7 Driver 与 agent 适配

driver 是 slot 内真正执行单个 trial 的组件，也是平台侧的扩展点。它的约定只有一条：trial 内部无论出什么问题都不抛异常，把结果作为数据报告，最后一条记录一定是 trial 结果。

PoC 实现的 `NativeTrialDriver` 不依赖 Harbor，直接按 8.4 的生命周期操作沙箱。agent 通过 `AgentAdapter` 接入：

```java
interface AgentAdapter {
    void setup(SandboxRuntime runtime, String sandbox, TrialSpec spec);
    Outcome run(SandboxRuntime runtime, String sandbox, TrialSpec spec, String executionId);
}
```

agent 适配的约定是把 ATIF 轨迹写到沙箱里的 `/logs/agent/trajectory.json`。PoC 内置一个 `mini` agent：一段只用 Python 标准库的工具调用循环，请求 OpenAI 兼容的接口，在容器里执行 bash 命令，边运行边写 ATIF v1.8。

接入 Claude Code、OpenHands 这类真实 agent 有两条路：逐个写 `AgentAdapter`，或者实现一个把 Harbor 当库调用的 driver 来复用它的全部适配。Harbor 的环境后端可以通过 import path 替换 **[文档]**，但它的文档没有描述单 trial 的入口 **[未核实]**，需要读源码确认。

## 10. 数据面

### 10.1 采集路径

原则：小而结构化的数据走 Flink 记录，大文件走对象存储并在记录里留引用。

| 数据 | 路径 |
|---|---|
| trial 结果（状态、reward、时间点、token 统计） | Flink 记录 |
| 轨迹步骤 | Flink 记录，每步一条 |
| 状态事件 | Flink 记录 |
| 完整的 `trajectory.json`、agent 日志、verifier 日志 | 对象存储，路径为 `<artifacts>/<run_id>/<trial_id>/<execution_id>/` |

- PoC 把这些文件放在 sink 目录下的 `_artifacts/`，同时把完整的 ATIF 文档作为一列存进结果表。生产环境中单个字段超过阈值时只保留 URI。
- PoC 在 agent 结束后一次性发出全部步骤。mini agent 已经是边运行边写轨迹文件，改成边跑边发只需要让 driver 跟踪这个文件，这样中途失败的 trial 也有部分轨迹。

### 10.2 Sink 类型与拓扑

sink 有没有全局 committer，决定了作业拓扑。

| sink | 提交方式 | 拓扑 |
|---|---|---|
| Lance | 每个 subtask 各自提交。并发的 append 互不冲突 **[PoC：4 个并发 committer]** | 单作业，全程 forward |
| Paimon、Iceberg | 一个并行度为 1 的全局 committer **[未核实]** | 拆成两个作业（见下） |

Lance sink 的两阶段提交 **[PoC]**：

- checkpoint 时，writer 把每张表缓冲的行写成 Lance fragment。此时数据文件已经落盘，但不属于任何表版本。
- checkpoint 完成后，committer 把这些 fragment 作为一个新版本追加到表里。读者要么看到整批，要么看不到。

对有全局 committer 的 sink，执行和入湖拆开：

```
执行作业:  TrialSource --forward--> BufferSink（FileSink 或 KafkaSink）
入湖作业:  BufferSource -> 解析 -> 湖 sink
```

入湖作业是普通的、可随意重放的流作业。这样昂贵且不可重放的部分（执行）与便宜且可重放的部分（入湖）互不影响。用户仍然只写一份 YAML，由编译器生成两个作业。

### 10.3 表结构

三张表，PoC 的 Lance 版本 **[PoC]**：

**`trial_executions`**：每次 execution 一行。

| 列 | 类型 | 说明 |
|---|---|---|
| `run_id`、`trial_id`、`execution_id` | string | 主键 |
| `task_id`、`agent_name`、`agent_version`、`model_name` | string | |
| `attempt`、`retries_used` | int32 | |
| `status`、`error_message` | string | 终态和原因 |
| `reward` | float64 | 主 reward |
| `rewards_json` | string | 全部 reward（`reward.json` 可以有多个指标） |
| `started_at`、`finished_at` | timestamp(ms, UTC) | |
| `agent_duration_ms` | int64 | |
| `total_steps` | int32 | |
| `total_prompt_tokens`、`total_completion_tokens`、`total_cached_tokens` | int64 | 来自 ATIF 的 `final_metrics` |
| `total_cost_usd` | float64 | |
| `atif_schema_version` | string | |
| `atif_json` | string | 完整的 ATIF 文档 |
| `artifacts_uri`、`host` | string | |

**`trajectory_steps`**：每个 ATIF step 一行。

| 列 | 类型 | 说明 |
|---|---|---|
| `run_id`、`trial_id`、`execution_id`、`step_id` | string、int32 | 主键 |
| `task_id`、`agent_name`、`model_name`、`attempt` | | 冗余的 trial 维度，方便直接分析 |
| `ts` | timestamp(ms, UTC) | |
| `source` | string | `system`、`user`、`agent` |
| `step_model_name` | string | 这一步实际使用的模型 |
| `message`、`reasoning_content` | string | |
| `tool_call_count` | int32 | |
| `tool_calls_json`、`observation_json` | string | ATIF 的 `tool_calls` 和 `observation` |
| `prompt_tokens`、`completion_tokens`、`cached_tokens` | int64 | |
| `cost_usd` | float64 | |

**`trial_events`**：阶段变迁，追加写入，用于进度监控。列为 `run_id`、`trial_id`、`execution_id`、`ts`、`phase`、`detail`。

Paimon 或 Iceberg 的版本用相同的列，`trial_executions` 和 `trajectory_steps` 建成主键表。

查询时的约定：每个 `trial_id` 取 `finished_at` 最新的一行作为它的结果。一个 trial 重试过时，这一行就是最后一次重试的结果。

### 10.4 幂等与去重

- `execution_id` 在每次实际启动 trial 时生成，不依赖 checkpoint 里的计数器。即使故障发生在 checkpoint 之前，重跑也不会和旧记录冲突 **[PoC]**。
- 三张表的主键都包含 `execution_id`。
- 被故障打断的 execution 不会有结果行。它在故障之前、已经被某次 checkpoint 提交的事件行会留在 `trial_events` 里 **[PoC]**；之后的输出还在 writer 的缓冲里，随 task 重启一起丢弃。所以分析应该以 `trial_executions` 为准，其他表按 `execution_id` 关联。
- Lance sink 的 committer 目前没有做提交去重：如果提交成功但确认丢失，恢复后会重复追加同一批 fragment。生产实现应该在事务属性里带上 checkpoint 标识并在提交前检查。

## 11. 容错

### 11.1 Flink 提供什么，不提供什么

Flink 保证的是队列和结果可恢复：任何故障之后，没跑完的 trial 一定会重跑，跑完的结果一定入湖且不重复。Flink 不保证运行中的 trial 能继续执行。

原因是 Flink 的恢复模型是"从 checkpoint 重放"，它假设重放便宜且确定；而一个 trial 可能已经运行了一小时、消耗了大量 token，并且不可重现。

### 11.2 故障矩阵

| 故障 | Flink 的行为 | 第一阶段的影响 | 第二阶段（11.4） |
|---|---|---|---|
| trial 内部失败（超时、沙箱崩溃、verify 失败） | 无，Reader 不抛异常 | 记为结果，按策略重试 **[PoC]** | 相同 |
| 单条链的 task 失败 | 只重启该 region | 重跑该 slot 的一个 trial **[PoC]** | TM 存活则接管 |
| TM 丢失 | 重启该 TM 上的各条链，申请新 TM | 重跑该 TM 上的 trial | 相同，沙箱已随 TM 消失 |
| JM 故障切换 | 所有 task 从最近的 checkpoint 重启 **[推断]** | 重跑全部在途 trial | TM 存活，全部接管 |
| checkpoint 连续失败超过容忍值 | 全局重启 | 重跑全部在途 trial | 全部接管 |
| sink 位置长时间不可写 | 各条链陆续失败重启 | 可能重跑全部在途 trial | 全部接管 |
| Enumerator 抛异常 | 全局重启 | 重跑全部在途 trial | 全部接管 |

第一阶段的实际风险集中在后四行：这些全局性故障会让所有在途 trial 重跑。数据不会错，损失的是已经花掉的时间和 token。并发越高、单个 trial 越长，这个损失越大。

### 11.3 配置要点

| 配置 | 取值 | 原因 |
|---|---|---|
| 运行模式 | STREAMING，有界 source | 需要 checkpoint；批模式下 sink 要等到输入结束才提交 |
| checkpoint 间隔 | 秒级到分钟级 | 状态很小（只有 trial 规格），代价低；间隔决定结果的可见延迟 |
| `execution.checkpointing.tolerable-failed-checkpoints` | 设为很大的值 | 默认值下 checkpoint 失败会触发全局重启 |
| task 结束后继续 checkpoint | 保持开启（默认） | 各 subtask 结束时间不同 |
| 重启策略 | 指数退避，不限次数 | 单条链反复失败不应终止整个 run |
| JM 高可用 | K8s HA | 解决单点 |
| Enumerator 代码 | 内部捕获所有异常并降级 | 它的异常会导致全局重启 |

### 11.4 第二阶段：沙箱守护进程与接管

目标是让 trial 的生命周期脱离 Flink task 的生命周期，使全局重启不再导致重跑。

- 每个 TM pod 里运行一个沙箱守护进程，独立于 task 线程。task 被取消时，沙箱继续运行。
- 在途 trial 的归属从 Reader 的状态移到 Enumerator 的状态。
- task 重新部署后，Reader 向本机守护进程查询存活的沙箱并上报，Enumerator 把对应的 trial 优先派回这个 Reader。Reader 重新连接沙箱，从上次的位置继续收集输出。
- 没有被认领的 trial 才重新入队运行。没有对应 trial 的沙箱由守护进程按超时清理。

这个阶段不改 Flink，但实现复杂度明显高于第一阶段，需要单独设计。

## 12. Flink 机制清单

### 12.1 直接使用

| 机制 | 用途 | PoC 是否用到 |
|---|---|---|
| FLIP-27 Source（SplitEnumerator、SourceReader、source event） | trial 调度与执行 | 是 |
| Sink V2（writer 加 committer 的两阶段提交） | 轨迹精确一次入表 | 是 |
| Checkpoint，task 结束后继续 checkpoint | 队列、在途 trial、sink 提交的一致性 | 是 |
| Region failover | 把局部故障的影响限制在一条链 | 是 |
| JM HA、Application Mode、Flink Kubernetes Operator | 消除单点，作业生命周期管理 | 否（MiniCluster） |
| 细粒度资源管理 | slot 即沙箱预算 | 否 |
| 外部资源框架 | 向 K8s 申请 GPU | 否 |
| 原生 K8s 资源管理、pod template | 按需申请和释放 TM，指定 Kata RuntimeClass | 否 |
| FileSystem 插件 | 上传大文件 | 否（本地文件） |
| Async I/O | 下游的 LLM 评审 | 否 |

### 12.2 在 Flink 之上新建

| 组件 | PoC 状态 |
|---|---|
| YAML 规范、校验、编译器 | 已实现（单资源类） |
| YAML 服务和命令行 | 已实现（进程内提交，无取消接口） |
| TrialSource（Enumerator 加 Reader） | 已实现（无并发组、无镜像亲和） |
| 沙箱运行时 | 已实现 Docker 版（无网络隔离） |
| Driver 和 agent 适配 | 已实现 native driver 和 mini agent |
| ATIF 展开和表映射 | 已实现 |
| Lance sink | 已实现（无提交去重） |
| LLM 网关对接 | 未实现 |

### 12.3 Flink 的缺口

这些都有绕过方式，不阻塞本设计，但值得向上游提出。

| 缺口 | 现状 | 本设计的绕过方式 |
|---|---|---|
| 异构 TM | 原生 K8s 下 TM 规格相同，文档只把异构 TM 列为未来方向 **[文档]** | 按 TM 规格拆成多个执行作业 |
| GPU 的 slot 级隔离 | "目前没有算子级隔离" **[文档]** | 沙箱运行时自己分配设备号 |
| 带资源规格的 slot 的弹性伸缩 | 不支持 **[文档]** | 有界作业在编译期确定并行度 |
| JM 故障切换时保留运行中的 task | 不支持，全部重启 **[推断]** | 第二阶段的守护进程与接管 |
| 按记录的动态资源和镜像 | 资源绑定在作业图上 | 资源类分桶加 pod 内的容器 |

## 13. 本地 PoC

### 13.1 范围

PoC 的三个约束：只用 CPU；容器只用 Docker，不做隔离；从 YAML 运行一个 agent，请求 mock LLM 端点，把 ATIF 以 Lance 表的形式写到桌面。

```
examples/benchmark.yaml
   -> bin/sof run（或 POST /v1/runs）
   -> Flink MiniCluster 上的作业:  TrialSource -> LanceSink
        每个 trial:  Docker 容器 -> mini agent -> mock LLM（容器，同一个 Docker 网络）
                     -> tests/test.sh -> trajectory.json
   -> ~/Desktop/agent-eval-lance/{trial_executions,trajectory_steps,trial_events}.lance
```

示例包含三个 Harbor 格式的 task（一个用预构建镜像，两个用 Dockerfile）和三个 mock 模型（每题都对、每题都错、每个 trial 的首个请求返回 429）。

### 13.2 PoC 与生产环境的对应

| 方面 | PoC | 生产环境 |
|---|---|---|
| Flink 集群 | 进程内的 MiniCluster | 原生 K8s 上的 Application 集群，JM HA |
| TaskManager | 本机 JVM | Kata 微虚机 pod |
| 容器运行时 | 本机的 Docker | TM pod 内的容器运行时 |
| 资源记账 | 无，Docker 直接限额 | 细粒度 slot 资源 |
| LLM 端点 | mock 容器 | 真实端点，经 LLM 网关 |
| sink | 本地目录的 Lance 表 | 对象存储上的 Lance、Paimon 或 Iceberg |
| 大文件 | sink 目录下的 `_artifacts/` | 对象存储 |
| YAML 服务 | 单进程，run 列表在内存里 | 无状态多副本，经 Kubernetes Operator 提交 |

作业图、Source、Sink、driver、agent、表结构在两边是同一份代码。

### 13.3 验证结果

2026-12-03 在一台 arm64 的 Mac 上运行，Flink 2.3.0、Lance Java SDK 15.0.0、Docker 29.7。

| 验证项 | 做法 | 结果 |
|---|---|---|
| 从 YAML 到 Lance 表 | `bin/sof run examples/benchmark.yaml` | 3 个 task × 3 个模型 = 9 个 trial，并发 3，约 10 秒跑完。桌面的三张表里有 12 次 execution、53 个轨迹步骤、57 条事件 |
| reward | 三个 mock 模型 | `mock-good` 全部 1.0；`mock-sloppy` 全部 0.0；`mock-flaky` 第一次执行 `RATE_LIMITED`，重试后 1.0 |
| ATIF 内容 | 检查 `trajectory.json` | `ATIF-v1.8`，含工具调用、容器里的真实输出（例如读到的脚本、修复后程序打印的 5）和每步的 token 数 |
| 两种镜像来源 | 一个 task 用 `docker_image`，两个用 Dockerfile | 都能运行；Dockerfile 的镜像按内容哈希只构建一次 |
| 失败即数据 | Docker 停止时运行 12 个 trial | 全部记为 `ENV_ERROR` 并重试一次，24 次 execution 入表，作业正常结束 |
| 并发提交 | 4 个并行的 Lance committer | 没有冲突，没有丢行 |
| region 隔离 | 用故障注入让 1 号 reader 在 agent 运行期间抛异常 | 见下 |
| YAML 服务 | `POST /v1/runs` 后轮询 `GET /v1/runs/{id}` | 返回 `run_id`，状态从 `RUNNING` 到 `FINISHED`，9 个 trial 都有结果 |
| 校验 | 提交带平台键的 YAML；Docker 停止时提交 | 分别返回 400（指出未知键和允许的键）和 503 |
| 清理 | 每次运行后检查 | 没有残留的 trial 容器 |

region 隔离的细节，来自 Flink 自己的日志：

- 作业启动时：`Built 3 new pipelined regions`，并行度是 3。三个算子链成了一个 task：`Source: trials -> lance: Writer -> lance: Committer`。
- 注入故障后：`1 tasks will be restarted to recover the failed task`。出错的链经历了 FAILED、重新部署、RUNNING；另外两条链全程保持 RUNNING，它们手上的 trial 正常完成。
- 被打断的 trial 自动重跑并得到结果。被打断的那次 execution 没有结果行，它的容器已被清理。

这次验证的局限：

- 故障发生时，那个 split 已经在 reader 的 checkpoint 状态里，所以走的是"reader 从 checkpoint 恢复 split"这条路径。"split 退回 Enumerator 重新派发"的路径没有被触发。
- 所有 task 都在同一个进程里，验证的是 Flink 的 region 划分和重启范围，不是 TM 进程丢失。
- 进度的可见延迟等于 checkpoint 间隔（PoC 是 5 秒），因为结果在 checkpoint 完成时才提交。

### 13.4 PoC 没有覆盖的部分

- 真实的 K8s、Kata、细粒度资源和 GPU。
- TM 丢失和 JM 故障切换。
- 网络隔离、凭据隔离、LLM 网关。
- 真实的 agent（Claude Code、OpenHands 等）和真实的模型。
- 规模：PoC 的并发是个位数。

## 14. 里程碑

| 阶段 | 内容 | 完成标准 |
|---|---|---|
| M0 本地 PoC | 第 13 节 | 一份 YAML 跑出 Lance 表 |
| M1 集群 MVP | 同一套代码部署到 K8s 上的 Flink，Kata TM 内运行容器；单个 CPU 资源类；对象存储上的 sink | 在真实集群上用一份 YAML 跑通一个 Harbor 数据集 |
| M2 | 细粒度资源、多资源类和 GPU、LLM 网关、网络隔离、镜像亲和、并发组、边跑边采集、真实 agent | 500 并发下杀掉任意一个 TM，只有该 TM 上的 trial 重跑 |
| M3 | 守护进程与接管、租户配额、Paimon 和 Iceberg sink | JM 故障切换后没有 trial 重跑 |

## 15. 待确认事项

### 15.1 需要容器团队确认

TM 已经基于 Kata，但在 Kata pod 内再运行容器是新的用法。M1 之前需要确认：

| # | 问题 | 影响 |
|---|---|---|
| 1 | Kata pod 内是否允许运行容器运行时（需要虚机内的特权或等效能力） | 决定方案能否直接落地 |
| 2 | 虚机内核是否支持 overlayfs、cgroup v2 和 netfilter | 镜像分层、资源限额、网络策略 |
| 3 | 镜像层缓存放在哪种卷上 | 共享文件系统上通常不能直接做 overlayfs **[推断]**，需要虚机内的块设备 |
| 4 | 单个 Kata pod 的 CPU 和内存上限 | 决定每个 TM 能放几个 slot |
| 5 | GPU 能否透传进 Kata 微虚机，再进入 pod 内的容器 | 只影响 GPU 资源类 |
| 6 | pod 访问镜像仓库和模型端点的网络路径 | 镜像拉取速度、出口策略 |

### 15.2 其他

| # | 问题 | 文档采用的默认值 |
|---|---|---|
| 1 | 生产环境的 sink 用 Lance、Paimon 还是 Iceberg | Lance（拓扑最简单） |
| 2 | 目标规模：并发 trial 数、单次 run 的 trial 总数、单个 trial 的时长分布 | 并发 500，单 trial 10 分钟到 2 小时 |
| 3 | 首批支持哪些 agent | 待定 |
| 4 | 是否部署 LLM 网关 | 部署 |

目标规模决定第二阶段（接管）的优先级：并发越高、trial 越长，全局重启的损失越大。

## 16. 未验证假设与依据

### 16.1 仍需验证的假设

| # | 假设 | 不成立时的后果 |
|---|---|---|
| H1 | 把沙箱内存声明为 slot 的 task off-heap 内存后，这部分内存确实能被 pod 内的容器使用，且 TM 不会因此被误杀 | 改用独立的记账方式，TM 规格需要手工计算 |
| H2 | Kata TM pod 内可以运行容器运行时（15.1 的第 1 到 3 项） | 沙箱需要改为外部服务，问题 3、4、5 不解决 |
| H3 | 细粒度资源管理在数百到数千个 slot 的规模下工作正常（它仍是 MVP 特性） | 退回粗粒度 slot，每个资源类一个集群 |
| H4 | Lance 的并发提交在对象存储上、数百个 committer 的规模下仍然可行 | 改用带缓冲层的两作业拓扑 |

另外有两处来自对 Flink 机制的了解、没有对照文档核实：JM 故障切换会重启流作业的全部 task；Paimon 和 Iceberg 的 sink 都有并行度为 1 的 committer。

### 16.2 依据

- Harbor：[task 配置](https://docs.harborframework.com/tasks/configuration.md)、[verifier](https://docs.harborframework.com/tasks/verifier.md)、[自定义环境](https://docs.harborframework.com/sandboxes/custom-sandboxes.md)、[自定义 agent](https://docs.harborframework.com/agents/custom-agents.md)、[多容器 task](https://docs.harborframework.com/tasks/multi-container.md)、[ATIF RFC](https://github.com/harbor-framework/harbor/blob/main/rfcs/0001-trajectory-format.md)
- Flink 2.3：[细粒度资源管理](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/finegrained_resource/)、[外部资源](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/advanced/external_resources/)、[故障恢复](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/task_failure_recovery/)、[原生 K8s](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/resource-providers/native_kubernetes/)
- Lance：Java SDK `org.lance:lance-core:15.0.0`，API 以 jar 内的类签名为准
