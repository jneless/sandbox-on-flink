# sandbox-on-flink 设计文档

用 Apache Flink 运行 agent benchmark，并把 ATIF 轨迹直接写入数据湖。用户只写一份 YAML。

- 状态：草案 v0.3（2026-12-03），附本地 PoC（第 13 节）
- v0.3 的主要变化：沙箱从“TM 内的嵌套容器”改为“TM pod 的第二个容器”，一个 TM 只有一个 slot。原因和备选方案见 9.10 节。
- 基线版本：Flink 2.3、Harbor task 格式 1.4、ATIF v1.8、Lance Java SDK 15.0、Kubernetes 加 Kata Containers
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
| 沙箱 | 运行一个 trial 的容器。在集群上，它是 TM pod 里的第二个容器 |
| runner | 沙箱容器里的一个小程序，替 TM 容器在沙箱内执行命令 |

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
- **Kata 只在 Flink 这一层被感知**。TaskManager 已经运行在 Kata 之上：平台方在 TM 的 pod template 里指定 RuntimeClass，trial 的沙箱是同一个 pod 里的第二个容器，由 K8s 和 Kata 直接拉起。容器团队看到的只是普通的 Flink pod，不需要为 agent 评测提供任何专门的沙箱服务。

## 3. 关键设计决策

| # | 决策 | 理由 |
|---|---|---|
| D1 | 用户接口是一份 YAML 加一个提交服务；平台细节放在独立的平台配置里 | 第 2 节的边界 |
| D2 | 一个 trial 是一个 FLIP-27 source split，运行 trial 就是"读取"这个 split | 调度器（SplitEnumerator）在 JM 上，天然有按需派发、失败回收、状态进 checkpoint 的能力 **[PoC]** |
| D3 | 一个 TM 只有一个 slot，一个 pod 同时只运行一个沙箱 | slot、pod、沙箱一一对应：资源直接写在 pod template 上由 K8s 执行，一个 pod 丢失只影响一个 trial |
| D4 | TM pod 是 Kata 微虚机，里面有两个容器：TM 容器和沙箱容器 | 沙箱由 K8s 和 Kata 作为 pod 的一部分拉起，TM 内部不需要容器运行时；TM 容器负责监督不可信的沙箱（9.2） |
| D5 | 执行链路只用 forward 连接，source 和 sink 链在一起 | 每条并行链是独立的 failover region，局部故障只影响一个 trial **[PoC]** |
| D6 | sink 没有全局 committer 时用单作业；有全局 committer 时拆成执行和入湖两个作业 | Lance 的并发 append 不冲突，可以每条链各自提交 **[PoC]**；Paimon 和 Iceberg 的全局 committer 会把所有链连成一个 region |
| D7 | trial 内部的失败是数据，不是异常 | 避免一个 trial 的问题触发 Flink 的故障恢复 **[PoC]** |
| D8 | 至少执行一次，按 `execution_id` 记录全部运行，查询时取最新 | trial 不可能精确一次执行，但结果可以做到不丢不重 |
| D9 | 资源类由平台定义，每个资源类一份 pod template；task 按 `task.toml` 声明的资源自动归类 | 用户不应该关心 pod 和 slot；同一个 Flink 集群里 TM 规格相同，所以资源按类划分 |
| D10 | trial 的执行逻辑（driver）和 agent 适配是平台侧的扩展点 | PoC 实现了不依赖 Harbor 的 driver；需要更多 agent 时可以接入 Harbor 的适配（Apache-2.0 **[文档]**） |
| D11 | trial 的镜像在派发时确定：调度器把目标 pod 的沙箱容器镜像改成 trial 的镜像 | Flink 先申请 pod、后派发 trial，pod 创建时还不知道它要跑哪个 trial；K8s 允许修改运行中 pod 的容器镜像 **[文档]** |

## 4. 概念映射

| Harbor | 本设计 |
|---|---|
| Task（`instruction.md`、`task.toml`、`environment/`、`tests/`） | 原样读取，`task.toml` 字段映射为 trial 规格 **[PoC]** |
| Trial | 一个 source split |
| Job | 一次 run，对应一个执行作业 |
| Orchestrator（`n_concurrent_trials`） | TrialEnumerator 加上 source 的并行度 |
| Environment 后端 | TM pod 里的沙箱容器 |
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
     |          |  TaskManager pod（Kata 微虚机，按需申请，一个 pod 一个 slot）|
     |          |    TM 容器:    TrialReader --forward--> Sink            |
     |          |                   |  通过 runner 启动、监控、收集        |
     |          |                   v                                    |
     |          |    沙箱容器:   [task 镜像: agent, 然后 verifier]         |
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
| GPU 管理 | GPU 写在资源类的 pod template 里的沙箱容器上，由 K8s 分配 |
| 沙箱管理 | 沙箱是 TM pod 里的第二个容器，由 K8s 和 Kata 拉起；K8s 层面只有 Flink 的 pod |
| 沙箱存储 | 沙箱使用所在 pod 的临时存储，trial 结束即收走日志并丢弃沙箱 |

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
| 资源类 | 每类一份 pod template：沙箱容器的 CPU、内存、GPU、临时存储，以及并发上限（见 7.3） |
| TM pod template | Kata RuntimeClass、TM 容器和沙箱容器、拷入 runner 的 init 容器、共享卷（见 9.1） |
| 网络 | 出口策略、镜像仓库和镜像站 |
| LLM 网关 | 地址、凭据签发方式 |
| 租户配额 | 每个用户或团队的并发上限和预算 |
| sink 白名单 | 用户可以写入哪些位置，用什么凭据 |
| Flink 参数 | checkpoint、重启策略、HA |

### 7.2 编译规则

编译器沿用 Flink CDC 的做法：YAML 解析成定义对象，再由 composer 翻译成 DataStream 作业。

1. 加载 task 元数据，展开 `tasks × agents × attempts` 得到 trial 列表。
2. 每个 task 按声明的资源归入一个资源类；超过平台上限的按上限执行（或按平台策略拒绝）。
3. 每个资源类生成一个执行作业，使用该类的 pod template。
4. 每个作业是一条 `TrialSource -> Sink` 链，并行度为 `min(平台上限, 用户的 max-concurrency, trial 数)`。一个 TM 一个 slot，所以 pod 数等于并行度。
5. 在 sink 位置创建尚不存在的表。
6. 以 Application Mode 通过 Flink Kubernetes Operator 提交。

PoC 实现了第 1、4、5 步和第 2 步的上限处理，资源类只有一个，作业提交到进程内的 MiniCluster。

### 7.3 资源类、pod 与 slot

资源类是平台概念。用户只在 `task.toml` 里声明 task 需要的资源（Harbor 本来就有这些字段），平台决定它落在哪一类。

每个资源类对应一份 TM pod template。一个 TM 只有一个 slot，所以 slot、pod、沙箱一一对应：

| 资源 | 写在哪里 | 由谁执行 |
|---|---|---|
| 沙箱的 CPU、内存、临时存储 | pod template 里沙箱容器的资源 | K8s |
| 沙箱的 GPU | 同上，例如 `nvidia.com/gpu` | K8s 的设备插件 |
| TM 容器的 CPU 和内存 | Flink 的 TM 资源配置 | K8s |

这样做的结果：

- 不再使用 Flink 的细粒度资源管理和外部资源框架。slot 没有资源规格，Flink 只需要知道一个 TM 有一个 slot。v0.2 里与它们相关的两个未验证假设随之消失。
- 同一个 Flink 集群里所有 TM pod 的规格相同 **[文档]**，所以每个资源类是一个独立的执行作业，由编译器拆分。
- 并行度在编译时确定，pod 数等于并行度。Flink 按 slot 需求申请 pod；reader 结束后 slot 空闲，pod 按超时释放。
- TM 容器只做等待和 I/O，应该配得很小。Flink 的 TM 进程有固定的内存开销，估计每个 pod 在几百 MB 到 1 GB 之间，需要实测（16.1 的 H2）。

PoC 运行在 MiniCluster 上，没有 pod。沙箱限额直接由 Docker 的 `--cpus` 和 `--memory` 执行。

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

设计上还有三项 PoC 没有实现：

- **设置镜像**：派发 trial 时，Enumerator 把目标 Reader 所在 pod 的沙箱容器镜像改成 trial 的镜像（9.3）。JM 本来就有管理 pod 的权限，TM 不需要新增权限。
- **并发组**：例如限制同一模型端点的并发 trial 数，额度有空余时才派发。作用范围是单个 source；跨资源类的限流由 LLM 网关负责。
- **镜像亲和**：优先把 trial 派给所在节点已有该镜像的 pod。

PoC 在提交时把矩阵全部展开后交给 Enumerator。trial 数达到百万级时应改为在 Enumerator 里惰性展开，状态里只保存游标。

### 8.3 TrialReader

- 每个 Reader 同时只持有一个 split（决策 D3）。trial 在工作线程里运行，产出的记录进入队列，由 task 线程非阻塞地发往下游 **[PoC]**。
- 一个 trial 在它的结果记录发往下游之后才算完成。因此一次 checkpoint 要么包含这个 split（恢复后重跑），要么包含这个 trial 的全部输出，不会出现输出了一半而 split 已经不在状态里的情况。
- 恢复后 Reader 发现手里有 split，就以新的 `execution_id` 重新运行。运行前先清理这个 trial 遗留的沙箱。
- Reader 不抛出 trial 层面的异常。只有自身逻辑错误或下游 sink 失败才会让 task 失败。

### 8.4 Trial 生命周期

```
ENV_STARTING -> AGENT_SETUP -> AGENT_RUNNING -> VERIFYING -> UPLOADING -> 终态
```

| 阶段 | 动作 |
|---|---|
| ENV_STARTING | 准备沙箱。集群上是把沙箱容器的镜像改成 trial 的镜像，等它用新镜像重启；PoC 是拉取或构建镜像后启动 Docker 容器 |
| AGENT_SETUP | 安装或拷入 agent，注入本次 trial 的模型地址和凭据 |
| AGENT_RUNNING | 运行 agent，受 `agent.timeout_sec` 限制 |
| VERIFYING | agent 结束后才把 `tests/` 拷进沙箱，运行 `tests/test.sh`，读取 `/logs/verifier/reward.json` 或 `reward.txt` **[文档]** |
| UPLOADING | 取出 `/logs`（含 `trajectory.json`），丢弃沙箱。集群上 `/logs` 是共享卷，TM 容器直接读取 |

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

verify 默认必须和 agent 在同一个沙箱里执行，因为测试检查的是容器的最终状态。所以 run 和 verify 逻辑上是两个阶段，物理上是同一个沙箱里的连续两步。只读轨迹的评分（例如 LLM 评审）应该做成下游的独立算子。

### 8.5 拓扑

每个资源类编译成一条链：

```
TrialSource  --forward-->  Sink writer  --forward-->  Sink committer
三者并行度相同，都等于并发 trial 数
```

- 整条链没有任何 shuffle，三个算子链成一个 task。每个并行 subtask 自成一个 failover region **[PoC]**：并行度为 3 时 Flink 建了 3 个 pipelined region，其中一条链失败时只重启了 1 个 task（见 13.3）。Flink 文档对 region 的定义是"通过 pipelined 数据交换相互通信的一组 task" **[文档]**，纯 forward 的并行链之间没有数据交换。
- 这要求 sink 没有全局 committer。Lance 满足（见 10.2）。

## 9. 沙箱

### 9.1 TM pod 结构

```
TM pod（Kata 微虚机，由 Flink 按需创建，一个 pod 一个 slot）
├─ init 容器：把 runner 程序拷进共享卷
├─ TM 容器（flink-main-container）：TM JVM，运行 TrialReader、driver 和 sink
├─ 沙箱容器：task 的镜像，入口是 runner，运行 agent 和 verifier
└─ 共享卷：runner 的 socket、/logs
```

- Flink 的 pod template 支持 init 容器和额外的容器 **[文档]**。所有 TM 共用一份 template，符合 Flink 原生 K8s 的模型。
- Kata 是一个 pod 一个微虚机，pod 里的容器都由虚机内的 agent 启动 **[文档]**。所以 trial 之间、trial 与宿主节点之间是虚机边界；同一个 pod 里沙箱容器和 TM 容器之间是容器边界。
- TM 内部没有容器运行时。沙箱容器由 kubelet 和 Kata 拉起，和任何 pod 里的容器一样。

### 9.2 TM 容器的作用

沙箱容器里运行的是不可信代码，TM 容器是它的监督者：

1. **让这个 pod 成为 Flink 的一部分**。向 JobManager 注册 slot、发心跳、参与 checkpoint。Flink 只认 TaskManager：没有它，调度器不会把 trial 派到这个 pod，pod 挂了也没人知道。
2. **监督 trial**。按顺序启动 agent、跑测试、执行超时、结束后清理。
3. **持有凭据并写结果**。读取轨迹、转成记录、两阶段提交入表。湖和对象存储的凭据只存在于这个容器里。
4. **和调度器对话**。上报终态，请求下一个 trial。

它不能省。去掉它之后这四件事只有三个去处：放进沙箱容器，不可信代码就拿到了凭据，还能伪造自己的结果；放到 pod 外面的共享 TM 里，那是 9.10 的独立沙箱 pod；完全不要 TM，那就不再是 Flink 作业。

它可以很薄：只做等待和 I/O，不做计算。

### 9.3 沙箱容器的生命周期

1. pod 创建时，沙箱容器用占位镜像启动，入口是 runner。
2. 派发 trial 时，Enumerator 把沙箱容器的镜像改成 trial 的镜像。K8s 允许修改运行中 pod 的容器镜像 **[文档]**；kubelet 发现镜像变化后用新镜像重启这个容器。后一点在 Kata 运行时和 TM pod 的重启策略下是否成立 **[未核实]**。
3. 新容器里 runner 启动，在共享卷上监听 socket。Reader 连上之后，trial 进入 AGENT_SETUP。
4. Reader 通过 runner 执行命令：启动 agent、跑测试。命令的超时由 runner 在沙箱内执行。
5. `/logs` 是共享卷，Reader 直接读取 `trajectory.json` 和 reward。
6. trial 结束后 Reader 清空共享卷。下一个 trial 从第 2 步开始，容器重启带来全新的文件系统。

pod 和 TM 的 JVM 在 trial 之间复用，容器不复用。

镜像拉不下来时，沙箱容器停在等待状态。Reader 等待超时后把这次执行记为 ENV_ERROR。

### 9.4 运行时接口

运行时是平台侧的扩展点，接口只有七个方法 **[PoC]**：

```java
interface SandboxRuntime {
    String ensureImage(TrialSpec spec);
    String start(String name, String image, double cpus, int memoryMb, Map<String, String> labels);
    Exec.Result exec(String sandbox, List<String> command, Map<String, String> env, String workdir, int timeoutSec);
    void copyIn(String sandbox, Path hostPath, String sandboxPath);
    void copyOut(String sandbox, String sandboxPath, Path hostDir);
    void remove(String sandbox);
    void removeByLabel(String label);
}
```

两种实现对同一个接口的含义不同，上层的 driver 不需要知道区别：

| 方法 | Docker 实现（PoC 已有） | 双容器实现（集群，未实现） |
|---|---|---|
| `ensureImage`、`start` | 拉取或构建镜像，启动容器 | 等待沙箱容器以 trial 的镜像重启、runner 就绪 |
| `exec` | `docker exec` | 通过 socket 让 runner 执行 |
| `copyIn`、`copyOut` | `docker cp` | 读写共享卷 |
| `remove` | 删除容器 | 清空共享卷；容器在下次换镜像时重建 |
| `removeByLabel` | 按标签清理遗留容器 | 不需要，沙箱随 pod 存在 |

### 9.5 资源限额

- 沙箱容器的 CPU、内存、临时存储限额写在 pod template 上，由 K8s 执行（PoC 用 Docker 的 `--cpus` 和 `--memory` **[PoC]**）。
- 沙箱容器因为内存超限被杀掉，不影响 TM 容器。Reader 把它记为这个 trial 的结果。
- 命令的超时在沙箱内部执行。只杀掉沙箱外的客户端不会终止沙箱里的命令。
- 多容器 task（`environment/docker-compose.yaml` **[文档]**）在这个形态下不支持：运行中的 pod 不能增加普通容器。需要时用 9.10 的独立沙箱 pod。

### 9.6 网络与凭据隔离

TM 容器和沙箱容器共享 pod 的网络命名空间。这是这个形态的主要代价：沙箱里的代码能访问 TM 在本地监听的端口，而 NetworkPolicy 是 pod 级的，区分不了两个容器。对策：

- Flink 内部通信开启双向 TLS，沙箱里的进程没有证书，连不上 TM 的端口。
- 或者由 init 容器在 pod 内设置按用户区分的防火墙规则，禁止沙箱的用户访问 TM 的端口。这需要虚机内的网络管理权限。
- pod 的出口用 NetworkPolicy 限制：只允许访问 JobManager、sink、LLM 网关和 task 声明的 `allowed_hosts`。

凭据：

- K8s 的 ServiceAccount token 只挂载进 TM 容器：在 pod 级关闭自动挂载，再显式挂给 TM 容器。
- 湖和对象存储的凭据只在 TM 容器里。
- LLM 凭据不直接进入沙箱。平台部署 LLM 网关：每个 trial 拿到一个只对网关有效、带预算上限、trial 结束即失效的临时 key。网关同时承担全局限流、token 和费用计量，它的请求日志还可以作为与 agent 无关的第二份轨迹来源。

PoC 没有做网络隔离和凭据签发：trial 容器接在一个普通的 Docker 网络上，传给 agent 的是一个假的 key。

### 9.7 镜像

- 镜像由节点的容器运行时拉取，缓存是节点级的，同一节点上的 pod 共享。
- pod 内没有构建能力。只有 `environment/Dockerfile` 的 task 必须预先构建并推送到镜像仓库，标签用 `environment/` 目录的内容哈希。PoC 用本机 Docker 现场构建，同一个 task 只构建一次 **[PoC]**。
- agent 的安装：PoC 把 agent 拷进容器。对需要安装依赖的 agent，把它预先装成只读目录挂载进沙箱容器，避免每个 trial 重复安装。

### 9.8 GPU

本设计涉及的 GPU 有三种用途，处理方式不同：

| 用途 | 处理方式 |
|---|---|
| LLM 推理 | 不在本系统内，通过 HTTP 端点调用 |
| task 环境需要 GPU（仿真、渲染；`task.toml` 的 `gpus`、`gpu_types`） | GPU 资源类。GPU 写在该类 pod template 的沙箱容器上，由 K8s 的设备插件分配 |
| 轨迹的后处理需要 GPU（向量化、视频编码、打分模型） | 下游的普通作业 |

一个 pod 只有一个沙箱，GPU 的归属由 K8s 决定，不需要 Flink 参与。GPU 需要透传进 Kata 微虚机，这一点要和容器团队确认（第 15 节）。PoC 只用 CPU。

### 9.9 Driver 与 agent 适配

driver 是 TM 容器里真正执行单个 trial 的组件，也是平台侧的扩展点。它的约定只有一条：trial 内部无论出什么问题都不抛异常，把结果作为数据报告，最后一条记录一定是 trial 结果。

PoC 实现的 `NativeTrialDriver` 不依赖 Harbor，直接按 8.4 的生命周期操作沙箱。agent 通过 `AgentAdapter` 接入：

```java
interface AgentAdapter {
    void setup(SandboxRuntime runtime, String sandbox, TrialSpec spec);
    Outcome run(SandboxRuntime runtime, String sandbox, TrialSpec spec, String executionId);
}
```

agent 适配的约定是把 ATIF 轨迹写到沙箱里的 `/logs/agent/trajectory.json`。PoC 内置一个 `mini` agent：一段只用 Python 标准库的工具调用循环，请求 OpenAI 兼容的接口，在容器里执行 bash 命令，边运行边写 ATIF v1.8。

接入 Claude Code、OpenHands 这类真实 agent 有两条路：逐个写 `AgentAdapter`，或者实现一个把 Harbor 当库调用的 driver 来复用它的全部适配。Harbor 的环境后端可以通过 import path 替换 **[文档]**，但它的文档没有描述单 trial 的入口 **[未核实]**，需要读源码确认。

### 9.10 备选方案

| 形态 | 做法 | 没有选它的原因 |
|---|---|---|
| TM 内嵌套容器（v0.2 的设计） | TM pod 内运行容器运行时，由它启动 trial 容器；一个 TM 多个 slot | 需要在 Kata pod 内运行容器运行时，这一点没有验证，是 v0.2 最大的风险；GPU 要透传两层 |
| 独立沙箱 pod | Reader 通过 K8s API 为每个 trial 创建一个独立的 pod，少量共享的 TM 只负责驱动 | 沙箱 pod 不归 Flink 管，“K8s 只看到 Flink 的 pod”不再成立；slot 只剩驱动位的含义 |

独立沙箱 pod 有双容器形态做不到的事：镜像和资源都能按 trial 指定，支持多容器 task，每个 trial 是全新的虚机，沙箱不随 TM 或 JM 的重启而消失。如果这些变成硬需求，或者 16.1 的 H1 不成立，就把它作为 `SandboxRuntime` 的又一种实现加进来，上层不变。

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
| 单条链的 task 失败 | 只重启该 region | 重跑一个 trial **[PoC]** | pod 存活则接管 |
| TM pod 丢失 | 重启它上面的那一条链，申请新 pod | 重跑一个 trial | 相同，沙箱已随 pod 消失 |
| JM 故障切换 | 所有 task 从最近的 checkpoint 重启 **[推断]** | 重跑全部在途 trial | pod 存活，全部接管 |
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

### 11.4 第二阶段：task 重启后接管沙箱

目标是让 trial 的生命周期脱离 Flink task 的生命周期，使全局重启不再导致重跑。

双容器形态已经具备前提：沙箱容器里的 runner 独立于 TM 容器里的 task 线程。JM 切换这类全局重启只重启 task，pod、TM 进程和沙箱容器都还在。

- 在途 trial 的归属从 Reader 的状态移到 Enumerator 的状态。
- task 重新部署后，Reader 向本 pod 的 runner 查询正在运行的 trial 并上报。Enumerator 把这个 trial 派回这个 Reader，Reader 从上次的位置继续收集输出。
- 没有被认领的 trial 才重新入队。Enumerator 给某个 pod 设置新镜像时，那里遗留的沙箱自然被替换。

TM 容器自身崩溃或 pod 丢失时，沙箱也随之消失，trial 重跑，这一点不变。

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
| 原生 K8s 资源管理 | 按 slot 需求申请和释放 TM pod | 否 |
| pod template | Kata RuntimeClass、双容器、init 容器、共享卷、沙箱的资源 | 否 |
| FileSystem 插件 | 上传大文件 | 否（本地文件） |
| Async I/O | 下游的 LLM 评审 | 否 |

v0.2 计划使用、现在不再需要的机制：细粒度资源管理和外部资源框架。一个 TM 一个 slot 之后，沙箱的资源和 GPU 都写在 pod template 上。

### 12.2 在 Flink 之上新建

| 组件 | 状态 |
|---|---|
| YAML 规范、校验、编译器 | PoC 已实现（单资源类） |
| YAML 服务和命令行 | PoC 已实现（进程内提交，无取消接口） |
| TrialSource（Enumerator 加 Reader） | PoC 已实现（无并发组、无镜像亲和） |
| Driver 和 agent 适配 | PoC 已实现 native driver 和 mini agent |
| ATIF 展开和表映射 | PoC 已实现 |
| Lance sink | PoC 已实现（无提交去重） |
| 沙箱运行时的 Docker 实现 | PoC 已实现（无网络隔离） |
| 沙箱运行时的双容器实现 | 未实现 |
| runner（沙箱容器里执行命令的程序）和拷入它的 init 容器 | 未实现 |
| Enumerator 设置 pod 的沙箱镜像 | 未实现 |
| 双容器的 TM pod template | 未实现 |
| LLM 网关对接 | 未实现 |

### 12.3 Flink 的缺口

这些都有绕过方式，不阻塞本设计。

| 缺口 | 现状 | 本设计的绕过方式 |
|---|---|---|
| 异构 TM | 原生 K8s 下同一集群的 TM 规格相同，文档只把异构 TM 列为未来方向 **[文档]** | 每个资源类一个执行作业 |
| 按 trial 创建 pod | Flink 先按 slot 需求申请 pod，再派发任务；pod 创建时不知道它要跑哪个 trial | 派发时修改沙箱容器的镜像；资源按资源类 |
| JM 故障切换时保留运行中的 task | 不支持，全部重启 **[推断]** | 第二阶段的接管 |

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
| TaskManager | 本机 JVM，多个 slot | Kata 微虚机 pod，两个容器，一个 slot |
| 沙箱 | 每个 trial 一个本机 Docker 容器 | pod 里的第二个容器，由 K8s 和 Kata 拉起 |
| 资源限额 | Docker 直接限额 | pod template 里沙箱容器的资源 |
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

- 真实的 K8s、Kata、双容器 TM pod、runner 和 GPU。
- TM 丢失和 JM 故障切换。
- 网络隔离、凭据隔离、LLM 网关。
- 真实的 agent（Claude Code、OpenHands 等）和真实的模型。
- 规模：PoC 的并发是个位数。

## 14. 里程碑

| 阶段 | 内容 | 完成标准 |
|---|---|---|
| M0 本地 PoC | 第 13 节 | 一份 YAML 跑出 Lance 表（已完成） |
| M1 集群 MVP | 同一套代码部署到 K8s 上的 Flink：双容器 TM pod、runner、调度器设置镜像；单个 CPU 资源类；对象存储上的 sink | 在真实集群上用一份 YAML 跑通一个 Harbor 数据集 |
| M2 | 多资源类和 GPU、LLM 网关、网络隔离、镜像预构建、并发组、边跑边采集、真实 agent | 500 并发下删掉任意一个 TM pod，只有它的那个 trial 重跑 |
| M3 | task 重启后接管沙箱、租户配额、Paimon 和 Iceberg sink | JM 故障切换后没有 trial 重跑 |

## 15. 待确认事项

### 15.1 需要容器团队确认

TM 已经基于 Kata。新的用法是在 TM pod 里放第二个容器，并在 pod 运行期间修改它的镜像。M1 之前需要确认：

| # | 问题 | 影响 |
|---|---|---|
| 1 | 修改运行中 pod 的容器镜像后，Kata 下那个容器是否会用新镜像重启 | 决定双容器形态能否直接落地；不成立就改用独立沙箱 pod |
| 2 | 集群的准入策略是否允许 Flink 的 JobManager 修改它创建的 pod | 同上 |
| 3 | 单个 Kata pod 的固定开销（虚机内存、启动时间）和规格上限 | 每个并发 trial 一个 pod，开销直接乘以并发数 |
| 4 | GPU 能否透传进 Kata 微虚机 | 只影响 GPU 资源类 |
| 5 | pod 内能否由 init 容器设置按用户区分的防火墙规则 | 沙箱容器与 TM 容器之间的网络隔离 |
| 6 | pod 访问镜像仓库和模型端点的网络路径，NetworkPolicy 是否可用 | 镜像拉取速度、出口策略 |

### 15.2 其他

| # | 问题 | 文档采用的默认值 |
|---|---|---|
| 1 | 生产环境的 sink 用 Lance、Paimon 还是 Iceberg | Lance（拓扑最简单） |
| 2 | 目标规模：并发 trial 数、单次 run 的 trial 总数、单个 trial 的时长分布 | 并发 500，单 trial 10 分钟到 2 小时 |
| 3 | 是否有多容器 task，或者要求每个 trial 使用全新的虚机 | 没有。有的话需要独立沙箱 pod（9.10） |
| 4 | 首批支持哪些 agent | 待定 |
| 5 | 是否部署 LLM 网关 | 部署 |

目标规模同时决定两件事：每个并发 trial 一个 TM 的总开销，以及第二阶段（接管）的优先级。并发越高、trial 越长，全局重启的损失越大。

## 16. 未验证假设与依据

### 16.1 仍需验证的假设

| # | 假设 | 不成立时的后果 |
|---|---|---|
| H1 | 修改运行中 pod 的沙箱容器镜像后，kubelet 会用新镜像重启它。在 Kata 运行时和 Flink TM pod 的重启策略下都成立 | 改用独立沙箱 pod（9.10） |
| H2 | 每个并发 trial 一个 TM 的开销可以接受：每个 pod 的 JVM 内存，以及 JobManager 管理数百到数千个 TM 的能力 | 改用独立沙箱 pod，由少量 TM 驱动 |
| H3 | 沙箱容器与 TM 容器共享网络命名空间的风险，可以用双向 TLS 或 pod 内的防火墙规则消除 | 同上 |
| H4 | Lance 的并发提交在对象存储上、数百个 committer 的规模下仍然可行 | 改用带缓冲层的两作业拓扑 |

v0.2 的两个假设不再适用：用 task off-heap 内存给沙箱记账，以及细粒度资源管理在大规模下是否可靠。

另外有三处来自对机制的了解、没有对照文档核实：JM 故障切换会重启流作业的全部 task；Paimon 和 Iceberg 的 sink 都有并行度为 1 的 committer；Flink 创建的 TM pod 使用什么重启策略。

### 16.2 依据

- Harbor：[task 配置](https://docs.harborframework.com/tasks/configuration.md)、[verifier](https://docs.harborframework.com/tasks/verifier.md)、[自定义环境](https://docs.harborframework.com/sandboxes/custom-sandboxes.md)、[自定义 agent](https://docs.harborframework.com/agents/custom-agents.md)、[多容器 task](https://docs.harborframework.com/tasks/multi-container.md)、[ATIF RFC](https://github.com/harbor-framework/harbor/blob/main/rfcs/0001-trajectory-format.md)
- Flink 2.3：[细粒度资源管理](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/finegrained_resource/)、[故障恢复](https://nightlies.apache.org/flink/flink-docs-stable/docs/ops/state/task_failure_recovery/)、[原生 K8s](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/resource-providers/native_kubernetes/)、[pod template](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-main/docs/custom-resource/pod-template)
- Kubernetes：[pod 的哪些字段可以修改](https://kubernetes.io/docs/concepts/workloads/pods/)、[kubelet 的容器哈希只包含镜像等字段（PR 124220）](https://github.com/kubernetes/kubernetes/pull/124220)
- Kata：[一个 pod 一个虚机](https://www.redhat.com/en/blog/comparing-red-hat-openshift-sandboxed-containers-bare-metal-and-peer-pods-deployments)、[虚机内的 agent 启动 pod 的容器](https://learn.microsoft.com/azure/aks/concepts-pod-sandboxing)
- Lance：Java SDK `org.lance:lance-core:15.0.0`，API 以 jar 内的类签名为准

