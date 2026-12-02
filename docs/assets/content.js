// Bilingual content of the architecture site. Every user-visible string is { en, zh }.
// Text may use `backticks` for inline code. Samples are real output of the local MVP runs.
(function () {
  "use strict";
  const L = (en, zh) => ({ en, zh });

  const ui = {
    "nav.layers": L("Architecture", "分层架构"),
    "nav.walkthrough": L("Walkthrough", "流程讲解"),
    "nav.faults": L("Failures", "故障场景"),
    "nav.mvp": L("Local MVP", "本地 MVP"),
    "nav.next": L("Next", "下一步"),
    "status.verified": L("Verified in MVP", "MVP 已验证"),
    "status.partial": L("Partly verified", "部分验证"),
    "status.design": L("Design only", "仅设计"),
    "footer": L(
      "sandbox-on-flink: design v0.3 and a local MVP. The numbers on this page come from runs on 2026-12-03.",
      "sandbox-on-flink：设计 v0.3 与本地 MVP。页面上的数字来自 2026-12-03 的运行。"
    ),
  };

  const hero = {
    kicker: L("Design v0.3 · local MVP verified on 2026-12-03", "设计 v0.3 · 本地 MVP 于 2026-12-03 验证"),
    title: L("Agent benchmarks on Flink, behind one YAML", "一份 YAML，在 Flink 上运行 agent 评测"),
    lead: L(
      "sandbox-on-flink runs agent benchmark trials as an Apache Flink job and writes their trajectories straight into lake tables. Users describe what to evaluate and where the trajectories go. Scheduling, containers and collection stay inside the Flink platform.",
      "sandbox-on-flink 把 agent 评测的 trial 作为 Apache Flink 作业运行，并把轨迹直接写入湖表。用户只描述评测什么、轨迹写到哪里；调度、容器和采集都留在 Flink 平台内部。"
    ),
    terms: L(
      "A trial is one (task, agent, model, attempt). Trajectories use ATIF, the Agent Trajectory Interchange Format of the Harbor framework, and tasks use Harbor's directory format unchanged.",
      "一个 trial 是 (task, agent, model, attempt) 的一次评测。轨迹采用 Harbor 框架的 ATIF 格式（Agent Trajectory Interchange Format），task 沿用 Harbor 的目录格式，不需要修改。"
    ),
    cta1: L("Walk through a run", "看一次运行的全过程"),
    cta2: L("See the local MVP", "看本地 MVP"),
    yamlLabel: L("All a user writes", "用户写的全部内容"),
    facts: [
      {
        title: L("What the user writes", "用户写什么"),
        body: L("One YAML: tasks, agents and models, and where trajectories go.", "一份 YAML：task、agent 和模型，以及轨迹写到哪里。"),
      },
      {
        title: L("What the platform does", "平台做什么"),
        body: L(
          "Compiles the YAML into a Flink job, runs every trial in a container and collects its ATIF trajectory.",
          "把 YAML 编译成 Flink 作业，在容器里运行每个 trial，并采集它的 ATIF 轨迹。"
        ),
      },
      {
        title: L("What comes out", "产出什么"),
        body: L("Three tables: trial executions, trajectory steps and events.", "三张表：trial 执行结果、轨迹步骤、事件。"),
      },
    ],
  };

  const yaml = `benchmark:
  tasks:
    - path: tasks                  # Harbor-format task directories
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
    on: [RATE_LIMITED, ENV_ERROR]`;

  const why = {
    title: L("Five problems of a single-process harness, and where each one goes", "单机评测框架的五个问题，各自由谁解决"),
    intro: L(
      "Harbor-style evaluation harnesses work well on one machine. These are the problems that appear at scale, and the part of this design that takes each one over.",
      "Harbor 这类评测框架在单机上运行良好。下面是规模变大后出现的问题，以及本设计中接手每个问题的部分。"
    ),
    cols: [L("Problem", "问题"), L("Where it goes", "由谁解决"), L("Status", "状态")],
    rows: [
      {
        problem: L("The harness is one process and a single point of failure.", "框架本身是单机进程，存在单点。"),
        answer: L(
          "JobManager high availability and checkpoints keep the trial queue and the results recoverable. The YAML service is stateless.",
          "JobManager 高可用加 checkpoint，trial 队列和结果都可恢复。YAML 服务无状态。"
        ),
        status: "partial",
        note: L("Recovery of a failed chain was verified; JobManager HA was not exercised.", "单条链的故障恢复已验证；JobManager 高可用没有覆盖。"),
      },
      {
        problem: L("Every log and trajectory is relayed through the harness process.", "日志和轨迹都要经过框架进程中转。"),
        answer: L(
          "Records flow from each TaskManager straight into the sink. Large files go directly to object storage.",
          "记录从各个 TaskManager 直接进入 sink，大文件直接写对象存储。"
        ),
        status: "verified",
      },
      {
        problem: L("GPUs for task environments have to be managed by hand on Kubernetes.", "任务环境需要的 GPU 要用户自己用 K8s 管理。"),
        answer: L(
          "GPUs are declared on the sandbox container in each resource class's pod template and assigned by Kubernetes.",
          "GPU 写在资源类的 pod template 里的沙箱容器上，由 K8s 分配。"
        ),
        status: "design",
      },
      {
        problem: L("Sandboxes need a separate scheduling service that few teams can operate.", "沙箱依赖外部调度服务，企业往往没有能力运维。"),
        answer: L(
          "Kubernetes starts each sandbox as the second container of a TaskManager pod, and the pod is a Kata microVM. Kubernetes only ever sees Flink pods.",
          "K8s 把每个沙箱作为 TaskManager pod 的第二个容器拉起，而这个 pod 是一个 Kata 微虚机。K8s 只看到 Flink 的 pod。"
        ),
        status: "partial",
        note: L("The MVP uses local Docker instead; the two-container pod and Kata were not exercised.", "MVP 用本机 Docker 代替；双容器 pod 和 Kata 没有覆盖。"),
      },
      {
        problem: L("Every sandbox depends on a storage service someone has to run.", "每个沙箱依赖自行管理的存储服务。"),
        answer: L(
          "A sandbox works on scratch storage that belongs to its pod. Its logs are collected when the trial ends and the sandbox is discarded.",
          "沙箱使用所在 pod 的临时存储。trial 结束时收走日志，随即丢弃沙箱。"
        ),
        status: "verified",
      },
    ],
  };

  // ---------------------------------------------------------------- layers
  const layers = {
    title: L("Three layers, three audiences", "三层架构，三类角色"),
    intro: L(
      "Each layer sees only what it needs. Click a component to see what it does, the design points behind it and how the MVP implements it.",
      "每一层只看到自己需要的东西。点击组件，查看它的职责、背后的设计要点和 MVP 里的实现。"
    ),
    labels: {
      role: L("What it does", "职责"),
      points: L("Design points", "设计要点"),
      poc: L("In the MVP", "MVP 实现"),
      prod: L("In production", "生产形态"),
    },
    bands: [
      {
        id: "user",
        name: L("User layer", "用户层"),
        owner: L("Benchmark users", "benchmark 用户"),
        sees: L("Sees one YAML, a status API and the result tables.", "只看到一份 YAML、一个状态接口和结果表。"),
        groups: [{ name: null, items: ["yaml", "api", "tables"] }],
      },
      {
        id: "platform",
        name: L("Platform layer", "平台层"),
        owner: L("Flink platform team", "Flink 平台方"),
        sees: L("Owns everything between the YAML and the tables.", "负责 YAML 和结果表之间的全部工作。"),
        groups: [
          { name: L("Entry", "接入"), items: ["service", "composer", "platformConfig"] },
          { name: L("Scheduling · JobManager", "调度 · JobManager"), items: ["enumerator"] },
          { name: L("Execution · TaskManager pod, one slot", "执行 · TaskManager pod（一个 slot）"), items: ["reader", "driver", "agent", "runtime", "sandbox"] },
          { name: L("Data", "数据"), items: ["sink"] },
        ],
      },
      {
        id: "infra",
        name: L("Infrastructure layer", "基础设施层"),
        owner: L("Container team and external services", "容器团队与外部服务"),
        sees: L("Sees only Flink's JobManager and TaskManager pods.", "只看到 Flink 的 JobManager 和 TaskManager pod。"),
        groups: [{ name: null, items: ["k8s", "registry", "llm", "storage"] }],
      },
    ],
    rules: [
      L(
        "Unknown keys in the user YAML are rejected, so platform settings cannot leak into the user interface.",
        "用户 YAML 里的未知键会被拒绝，平台配置不可能渗透进用户接口。"
      ),
      L(
        "Containers, resources, network and Flink settings live in `platform.yaml`, which users never see.",
        "容器、资源、网络和 Flink 参数都在 `platform.yaml` 里，用户看不到。"
      ),
      L(
        "Kata is visible only at the Flink layer: it is a RuntimeClass in the TaskManager pod template. Kubernetes sees ordinary Flink pods.",
        "Kata 只在 Flink 这一层被感知：它是 TaskManager pod template 里的 RuntimeClass。K8s 看到的是普通的 Flink pod。"
      ),
    ],
    components: {
      yaml: {
        name: L("benchmark.yaml", "benchmark.yaml"),
        role: L(
          "Describes what to evaluate and where the trajectories go. It is the whole user interface for defining a run.",
          "描述评测什么、轨迹写到哪里。它是用户定义一次运行的全部接口。"
        ),
        points: [
          L("Three sections: `benchmark` (tasks, agents, models, attempts), `sink`, and an optional `pipeline` (name, concurrency cap, retries).", "三段内容：`benchmark`（task、agent、模型、重复次数）、`sink`、可选的 `pipeline`（名字、并发上限、重试）。"),
          L("Modelled on the Flink CDC pipeline YAML: `benchmark` plays the role of its `source`.", "结构参照 Flink CDC 的 pipeline YAML：`benchmark` 对应它的 `source`。"),
          L("Tasks are Harbor-format directories and need no change.", "task 是 Harbor 格式的目录，不需要修改。"),
        ],
        poc: L("`examples/benchmark.yaml`, parsed by `spec/BenchmarkSpec.java`.", "`examples/benchmark.yaml`，由 `spec/BenchmarkSpec.java` 解析。"),
        prod: L("The same file. Task sources also include a registry dataset or a lake table.", "同一份文件。task 来源还可以是 registry 里的数据集或湖表。"),
      },
      api: {
        name: L("Submit and status", "提交与状态"),
        role: L("How a user starts a run and follows it: a command line and an HTTP API.", "用户发起运行和跟踪进度的入口：命令行和 HTTP 接口。"),
        points: [
          L("`POST /v1/runs` takes the YAML and returns a run id; `GET /v1/runs/{id}` reports a coarse state and counts per terminal status.", "`POST /v1/runs` 接收 YAML 并返回 run id；`GET /v1/runs/{id}` 返回粗粒度状态和各终态的数量。"),
          L("Nothing in a response uses Flink vocabulary.", "返回内容里没有任何 Flink 的概念。"),
          L("A user error returns 400; an unavailable platform returns 503.", "用户错误返回 400，平台不可用返回 503。"),
        ],
        poc: L("`bin/sof run`, `bin/sof serve` (`cli/Main.java`, `service/HttpService.java`). No cancel endpoint yet.", "`bin/sof run`、`bin/sof serve`（`cli/Main.java`、`service/HttpService.java`）。还没有取消接口。"),
        prod: L("The same API behind a load balancer, with authentication and per-tenant quotas.", "同一套接口，放在负载均衡之后，加上认证和租户配额。"),
      },
      tables: {
        name: L("Result tables", "结果表"),
        role: L("Where the run's output lands and where users read it. The tables are the product.", "运行产出的落地位置，也是用户读取结果的地方。表就是产品本身。"),
        points: [
          L("`trial_executions`: one row per execution, with status, reward, token totals and the full ATIF document.", "`trial_executions`：每次执行一行，含状态、reward、token 合计和完整的 ATIF 文档。"),
          L("`trajectory_steps`: one row per ATIF step. `trial_events`: phase changes.", "`trajectory_steps`：每个 ATIF step 一行。`trial_events`：阶段变迁。"),
          L("A retried trial has several rows. Its result is the row with the latest `finished_at`.", "重试过的 trial 有多行。它的结果是 `finished_at` 最新的那一行。"),
        ],
        poc: L("Three Lance tables under `~/Desktop/agent-eval-lance`.", "`~/Desktop/agent-eval-lance` 下的三张 Lance 表。"),
        prod: L("Lance, Paimon or Iceberg on object storage.", "对象存储上的 Lance、Paimon 或 Iceberg。"),
      },
      service: {
        name: L("YAML service", "YAML 服务"),
        role: L("Validates a submitted YAML, compiles it, submits the Flink job and reports status.", "校验提交的 YAML、编译、提交 Flink 作业，并报告状态。"),
        points: [
          L("Stateless: job state comes from Flink and progress from the result tables.", "无状态：作业状态来自 Flink，进度来自结果表。"),
          L("Checks that the platform can run trials before it submits, so it never starts a job that is bound to fail.", "提交前先检查平台能否运行 trial，不会启动一个注定失败的作业。"),
        ],
        poc: L("`service/RunService.java`; the list of runs is kept in memory.", "`service/RunService.java`；run 列表放在内存里。"),
        prod: L("Several replicas; submission through the Flink Kubernetes Operator.", "多副本；通过 Flink Kubernetes Operator 提交。"),
      },
      composer: {
        name: L("Composer", "编译器"),
        role: L("Turns the user YAML plus the platform config into a Flink job graph.", "把用户 YAML 和平台配置合起来，生成 Flink 作业图。"),
        points: [
          L("Expands tasks × agents × attempts into trials.", "把 tasks × agents × attempts 展开成 trial。"),
          L("Parallelism = min(platform cap, user cap, number of trials).", "并行度 = min(平台上限, 用户上限, trial 数)。"),
          L("Creates missing tables at the sink once, before any writer starts.", "在任何 writer 启动之前，一次性创建 sink 位置缺少的表。"),
        ],
        poc: L("`compile/Composer.java`, `task/TaskLoader.java`. One resource class.", "`compile/Composer.java`、`task/TaskLoader.java`。只有一个资源类。"),
        prod: L("Also sorts tasks into resource classes and emits one job per class, each with its own pod template.", "还会把 task 归入资源类，每个资源类生成一个作业，各有自己的 pod template。"),
      },
      platformConfig: {
        name: L("platform.yaml", "platform.yaml"),
        role: L("The platform team's configuration: everything about containers, resources and Flink.", "平台方的配置：容器、资源和 Flink 相关的一切。"),
        points: [
          L("Container runtime, network, default image, per-sandbox resource caps, concurrency cap, checkpoint interval.", "容器运行时、网络、默认镜像、沙箱资源上限、并发上限、checkpoint 间隔。"),
          L("A task that asks for more than the cap runs at the cap.", "task 声明的资源超过上限时，按上限执行。"),
        ],
        poc: L("`conf/platform.yaml`, loaded by `spec/PlatformConfig.java`.", "`conf/platform.yaml`，由 `spec/PlatformConfig.java` 加载。"),
        prod: L("Adds one two-container pod template per resource class, with the Kata RuntimeClass, plus egress policy, the LLM gateway and tenant quotas.", "增加每个资源类一份双容器的 pod template（带 Kata RuntimeClass），以及出口策略、LLM 网关和租户配额。"),
      },
      enumerator: {
        name: L("TrialEnumerator", "TrialEnumerator"),
        role: L("The scheduler of a run. It is the split enumerator of a Flink source and runs on the JobManager.", "一次运行的调度器。它是 Flink source 的 split enumerator，运行在 JobManager 上。"),
        points: [
          L("One trial is one source split. Running the trial is \"reading\" the split.", "一个 trial 就是一个 source split，运行 trial 就是“读取”这个 split。"),
          L("Pull-based: a reader gets a trial only when it asks, so long and short trials do not queue behind each other.", "按需派发：reader 请求时才给它一个 trial，长短不一的 trial 不会互相排队。"),
          L("Retries: a reader reports each terminal status; retryable ones go back into the queue.", "重试：reader 上报每个终态，可重试的重新入队。"),
          L("The run ends when the queue is empty and every reader is idle. The queue is part of every checkpoint.", "队列为空且所有 reader 空闲时结束。队列随每次 checkpoint 持久化。"),
        ],
        poc: L("`source/TrialEnumerator.java`. No concurrency groups or image affinity.", "`source/TrialEnumerator.java`。没有并发组和镜像亲和。"),
        prod: L("Also sets the sandbox image on the reader's pod when it hands out a trial, and adds concurrency groups per model endpoint.", "派发 trial 时还负责把 reader 所在 pod 的沙箱镜像改成 trial 的镜像，并增加按模型端点的并发组。"),
      },
      reader: {
        name: L("TrialReader", "TrialReader"),
        role: L("Runs trials in a TaskManager slot, one at a time, and emits their output as Flink records.", "在 TaskManager 的 slot 里逐个运行 trial，并把产出作为 Flink 记录发出。"),
        points: [
          L("One TaskManager has one slot and one sandbox, so slot, pod and sandbox line up one to one.", "一个 TaskManager 只有一个 slot 和一个沙箱，slot、pod、沙箱一一对应。"),
          L("The trial runs on a worker thread; the task thread only forwards records.", "trial 在工作线程里运行，task 线程只负责转发记录。"),
          L("A trial counts as done only after its result record went downstream. A checkpoint therefore holds either the split or the trial's complete output.", "结果记录发往下游之后 trial 才算完成。所以一次 checkpoint 要么包含这个 split，要么包含它的全部输出。"),
        ],
        poc: L("`source/TrialReader.java`.", "`source/TrialReader.java`。"),
        prod: L("The same code in the TaskManager container of a two-container pod.", "同一份代码，运行在双容器 pod 的 TaskManager 容器里。"),
      },
      driver: {
        name: L("Trial driver", "Trial driver"),
        role: L("Walks one trial through its lifecycle inside the slot.", "在 slot 内带着一个 trial 走完生命周期。"),
        points: [
          L("ENV_STARTING → AGENT_SETUP → AGENT_RUNNING → VERIFYING → UPLOADING → terminal status.", "ENV_STARTING → AGENT_SETUP → AGENT_RUNNING → VERIFYING → UPLOADING → 终态。"),
          L("Failures inside a trial are data, never exceptions: the last record is always the trial result.", "trial 内部的失败是数据，不是异常：最后一条记录一定是 trial 结果。"),
          L("Every run of a trial gets a fresh execution id, so a rerun never collides with earlier rows.", "trial 的每次运行都有新的 execution id，重跑不会和旧记录冲突。"),
        ],
        poc: L("`driver/NativeTrialDriver.java`, independent of Harbor.", "`driver/NativeTrialDriver.java`，不依赖 Harbor。"),
        prod: L("Same interface; a Harbor-backed driver is an option for reusing its agent adapters.", "接口不变；可以增加一个基于 Harbor 的 driver 来复用它的 agent 适配。"),
      },
      agent: {
        name: L("Agent adapter", "Agent 适配"),
        role: L("Knows how to put one kind of agent into a sandbox and start it.", "负责把某一种 agent 放进沙箱并启动。"),
        points: [
          L("Contract: the agent leaves an ATIF trajectory at `/logs/agent/trajectory.json`.", "约定：agent 把 ATIF 轨迹写到 `/logs/agent/trajectory.json`。"),
          L("The model endpoint and credentials are injected per trial.", "模型地址和凭据按 trial 注入。"),
        ],
        poc: L("`mini`: a tool-calling loop in the Python standard library (`agents/mini/agent.py`) that writes ATIF v1.8 as it runs.", "`mini`：一段只用 Python 标准库的工具调用循环（`agents/mini/agent.py`），边运行边写 ATIF v1.8。"),
        prod: L("Adapters for real agents such as Claude Code or OpenHands.", "为 Claude Code、OpenHands 等真实 agent 编写适配。"),
      },
      runtime: {
        name: L("Sandbox runtime", "沙箱运行时"),
        role: L("Prepares, operates and discards the sandbox on behalf of the driver.", "替 driver 准备、操作和丢弃沙箱。"),
        points: [
          L("A seven-method interface: ensure image, start, exec, copy in, copy out, remove, remove by label.", "七个方法的接口：准备镜像、启动、执行、拷入、拷出、销毁、按标签清理。"),
          L("CPU and memory limits are enforced by the container runtime; timeouts run inside the container.", "CPU 和内存限额由容器运行时强制执行；超时在容器内部执行。"),
          L("Task images are pulled, or built once per content hash of the task's `environment/` directory.", "task 镜像直接拉取，或按 `environment/` 目录的内容哈希只构建一次。"),
        ],
        poc: L("`sandbox/DockerSandboxRuntime.java`, driving the local Docker CLI. No network isolation.", "`sandbox/DockerSandboxRuntime.java`，通过 docker 命令行操作本机 Docker。没有网络隔离。"),
        prod: L(
          "The same interface backed by the pod's sandbox container: the image is set on the pod, commands go through a small runner, and files go through a shared volume.",
          "同一个接口，背后是 pod 里的沙箱容器：镜像设置在 pod 上，命令通过一个小的 runner 程序执行，文件通过共享卷传递。"
        ),
      },
      sandbox: {
        name: L("Sandbox container", "沙箱容器"),
        role: L(
          "The second container of the TaskManager pod. It runs the task image and everything untrusted: the agent and the tests.",
          "TaskManager pod 里的第二个容器。它运行 task 的镜像，以及所有不可信的东西：agent 和测试。"
        ),
        points: [
          L("Kubernetes and Kata start it as part of the pod, so the TaskManager needs no container runtime of its own.", "它由 K8s 和 Kata 作为 pod 的一部分拉起，TaskManager 自己不需要容器运行时。"),
          L("Every trial gets a fresh container: the scheduler sets the trial's image on the pod and the kubelet restarts this container with it. The pod and the TaskManager JVM are reused.", "每个 trial 得到一个全新的容器：调度器把 trial 的镜像设置到 pod 上，kubelet 用它重启这个容器。pod 和 TaskManager 的 JVM 复用。"),
          L("Its entry point is a small runner, copied in by an init container, that executes commands for the TaskManager container over a socket on a shared volume.", "它的入口是一个小的 runner 程序，由 init 容器拷入，通过共享卷上的 socket 替 TaskManager 容器执行命令。"),
          L("It holds no credentials. The TaskManager container supervises it: lifecycle, timeouts, collecting and committing results.", "它不持有任何凭据。TaskManager 容器负责监督它：生命周期、超时、采集和提交结果。"),
        ],
        poc: L("One Docker container per trial, started by the Docker runtime.", "每个 trial 一个 Docker 容器，由 Docker 运行时启动。"),
        prod: L(
          "As described above. It still has to be confirmed on the cluster that an image change restarts the container under Kata.",
          "如上所述。还需要在集群上确认：Kata 下修改镜像会重启这个容器。"
        ),
      },
      sink: {
        name: L("Sink", "Sink"),
        role: L("Writes trial output to the tables with a two-phase commit tied to Flink checkpoints.", "把 trial 产出写入表，两阶段提交与 Flink 的 checkpoint 绑定。"),
        points: [
          L("At a checkpoint the writer turns buffered rows into Lance fragments, which are not yet visible. When the checkpoint completes, the committer appends them as one table version.", "checkpoint 时 writer 把缓冲的行写成 Lance fragment，此时还不可见。checkpoint 完成后，committer 把它们作为一个表版本追加进去。"),
          L("Concurrent appends to a Lance table do not conflict, so every parallel chain commits on its own and no global committer ties the chains together.", "Lance 表的并发追加互不冲突，所以每条并行链各自提交，没有全局 committer 把各条链连在一起。"),
          L("A sink with a global committer (Paimon, Iceberg) would instead need a buffer and a second, replayable ingestion job.", "有全局 committer 的 sink（Paimon、Iceberg）则需要加缓冲层和第二个可重放的入湖作业。"),
        ],
        poc: L("`sink/LanceSink.java`, `sink/LanceTables.java`. No commit deduplication yet.", "`sink/LanceSink.java`、`sink/LanceTables.java`。还没有提交去重。"),
        prod: L("The same sink writing to object storage, with deduplication keyed by checkpoint.", "同一个 sink 写对象存储，并按 checkpoint 做提交去重。"),
      },
      k8s: {
        name: L("Kubernetes + Kata", "Kubernetes + Kata"),
        role: L("Hosts the Flink pods. Operated by the container team.", "承载 Flink 的 pod。由容器团队运维。"),
        points: [
          L("Each TaskManager pod is a Kata microVM with two containers: the TaskManager and the sandbox. Trials are separated from each other and from the host node by a VM.", "每个 TaskManager pod 是一个 Kata 微虚机，里面有两个容器：TaskManager 和沙箱。trial 之间、trial 与宿主节点之间都是虚机边界。"),
          L("Flink requests and releases TaskManager pods as the run needs them.", "Flink 按运行的需要申请和释放 TaskManager pod。"),
          L("The main item to confirm with the container team: under Kata, changing the image of a container in a running pod restarts that container.", "最需要和容器团队确认的一项：Kata 下修改运行中 pod 的容器镜像，会重启那个容器。"),
        ],
        poc: L("Not present. The TaskManager is a local JVM and containers run on local Docker.", "没有。TaskManager 是本机 JVM，容器运行在本机 Docker 上。"),
        prod: L("An existing cluster with Kata-based TaskManagers.", "现有集群，TaskManager 已基于 Kata。"),
      },
      registry: {
        name: L("Image registry", "镜像仓库"),
        role: L("Serves task images to the sandbox runtime.", "向沙箱运行时提供 task 镜像。"),
        points: [
          L("A task either names a prebuilt image or ships a Dockerfile.", "task 要么指定预构建镜像，要么自带 Dockerfile。"),
          L("Images are pulled by the node's container runtime and cached per node.", "镜像由节点的容器运行时拉取，按节点缓存。"),
        ],
        poc: L("Docker Hub for `python:3.12-slim`; Dockerfile tasks are built locally.", "从 Docker Hub 拉取 `python:3.12-slim`；Dockerfile 的 task 在本地构建。"),
        prod: L("An internal registry and mirror. Images must be prebuilt: a pod has no way to build one.", "内部镜像仓库和镜像站。镜像必须预先构建：pod 内没有构建能力。"),
      },
      llm: {
        name: L("LLM endpoint", "LLM 端点"),
        role: L("The model under evaluation, reached over an OpenAI-compatible HTTP API.", "被评测的模型，通过 OpenAI 兼容的 HTTP 接口访问。"),
        points: [
          L("Inference is outside this system.", "推理不在本系统之内。"),
          L("In production an LLM gateway issues a short-lived, budget-capped key per trial, so real credentials never enter a sandbox.", "生产环境由 LLM 网关为每个 trial 签发带预算上限的临时 key，真实凭据不进入沙箱。"),
        ],
        poc: L("`poc/mock-llm/server.py`: a mock endpoint with three scripted models.", "`poc/mock-llm/server.py`：一个 mock 端点，内置三个按脚本应答的模型。"),
        prod: L("Real endpoints behind a gateway that also rate-limits and meters usage.", "真实端点，前面有网关负责限流和用量计量。"),
      },
      storage: {
        name: L("Storage", "存储"),
        role: L("Holds the result tables and the raw files of every execution.", "存放结果表和每次执行的原始文件。"),
        points: [
          L("Small structured data travels as Flink records; large files are written directly and referenced by path.", "小而结构化的数据走 Flink 记录；大文件直接写入，记录里只留路径。"),
        ],
        poc: L("A local directory; raw files under `_artifacts/`.", "本地目录；原始文件在 `_artifacts/` 下。"),
        prod: L("Object storage.", "对象存储。"),
      },
    },
  };

  // ---------------------------------------------------------------- walkthrough
  const diagram = {
    bands: {
      user: L("User layer", "用户层"),
      platform: L("Flink platform layer", "Flink 平台层"),
      infra: L("Infrastructure and external services", "基础设施与外部服务"),
    },
    boxes: {
      jm: L("JobManager", "JobManager"),
      tm: L("TaskManager pod · one slot · Kata microVM", "TaskManager pod · 一个 slot · Kata 微虚机"),
    },
    nodes: {
      yaml: { title: L("benchmark.yaml", "benchmark.yaml"), sub: L("tasks · agents · sink", "task · agent · sink") },
      tables: { title: L("Result tables", "结果表"), sub: L("Lance", "Lance") },
      service: { title: L("YAML service", "YAML 服务"), sub: L("validate · submit", "校验 · 提交") },
      compiler: { title: L("Composer", "编译器"), sub: L("+ platform.yaml", "+ platform.yaml") },
      enumerator: { title: L("TrialEnumerator", "TrialEnumerator"), sub: L("queue · retries", "队列 · 重试") },
      reader: { title: L("TrialReader", "TrialReader"), sub: L("one trial at a time", "同时一个 trial") },
      sink: { title: L("Sink", "Sink"), sub: L("writer → committer", "writer → committer") },
      driver: { title: L("Trial driver", "Trial driver"), sub: L("trial lifecycle", "trial 生命周期") },
      sandbox: { title: L("Sandbox container", "沙箱容器"), sub: L("task image · agent, verifier", "task 镜像 · agent、verifier") },
      registry: { title: L("Image registry", "镜像仓库"), sub: null },
      llm: { title: L("LLM endpoint", "LLM 端点"), sub: null },
      k8s: { title: L("Kubernetes + Kata", "Kubernetes + Kata"), sub: L("container team", "容器团队") },
    },
    edgeLabels: {
      records: L("records", "记录"),
      hosts: L("hosts", "承载"),
    },
  };

  const walkthrough = {
    title: L("One run, step by step", "一次运行，逐步讲解"),
    intro: L(
      "Follow the example run from the YAML to the tables. Pick a step on the left or use the arrow keys; the tabs under the diagram show what happens, real output from the local MVP, what happens on failure and where the code is.",
      "跟着示例运行，从 YAML 一路走到结果表。在左侧选择步骤，或使用方向键；图下方的标签页分别展示发生了什么、本地 MVP 的真实输出、出错时怎么办以及代码位置。"
    ),
    tabs: {
      what: L("What happens", "发生了什么"),
      data: L("Real output", "真实输出"),
      fail: L("If it fails", "出错时"),
      code: L("Code", "代码"),
    },
    prev: L("Previous", "上一步"),
    next: L("Next", "下一步"),
    stepWord: L("Step", "步骤"),
    of: L("of", "/"),
    layerNames: {
      user: L("User", "用户"),
      platform: L("Platform", "平台"),
      infra: L("Infrastructure", "基础设施"),
    },
    steps: [
      {
        id: "yaml",
        layer: "user",
        title: L("Write the YAML", "写 YAML"),
        summary: L("The user describes what to evaluate and where the trajectories go.", "用户描述评测什么、轨迹写到哪里。"),
        nodes: ["yaml"],
        edges: [],
        what: [
          L("`benchmark` lists the tasks, the agent and model combinations, and how many attempts each combination gets.", "`benchmark` 列出 task、agent 和模型的组合，以及每个组合重复几次。"),
          L("`sink` says where the trajectories go. `pipeline` is optional: a name, a concurrency cap and a retry policy.", "`sink` 指定轨迹写到哪里。`pipeline` 是可选的：名字、并发上限和重试策略。"),
          L("Tasks are Harbor-format directories: `instruction.md`, `task.toml`, `environment/` and `tests/test.sh`.", "task 是 Harbor 格式的目录：`instruction.md`、`task.toml`、`environment/` 和 `tests/test.sh`。"),
          L("Nothing here mentions Flink, Kubernetes or containers.", "这里没有任何 Flink、K8s 或容器相关的内容。"),
        ],
        sample: { label: L("examples/benchmark.yaml", "examples/benchmark.yaml"), code: yaml },
        fail: L("Nothing runs yet. Mistakes are caught in the next step.", "此时还没有任何东西运行。错误会在下一步被发现。"),
        code: ["examples/benchmark.yaml", "src/main/java/io/sof/spec/BenchmarkSpec.java"],
      },
      {
        id: "submit",
        layer: "platform",
        title: L("Submit and validate", "提交与校验"),
        summary: L("The YAML service checks the YAML and the platform before anything starts.", "YAML 服务在启动任何东西之前，先检查 YAML 和平台状态。"),
        nodes: ["yaml", "service"],
        edges: ["yaml-service"],
        what: [
          L("The user runs `sof run benchmark.yaml` or posts the YAML to `/v1/runs`. Both go through the same code.", "用户执行 `sof run benchmark.yaml`，或把 YAML 提交到 `/v1/runs`。两者走同一段代码。"),
          L("Unknown keys are rejected with the list of keys allowed at that position.", "未知的键会被拒绝，并提示该位置允许哪些键。"),
          L("Missing task files, duplicate task names and duplicate agent and model pairs are reported now.", "task 文件缺失、task 重名、agent 和模型组合重复，都在此时报告。"),
          L("The service then checks that the platform can run trials at all.", "随后服务检查平台当前能否运行 trial。"),
        ],
        sample: {
          label: L("Responses of the YAML service", "YAML 服务的返回"),
          code: `$ curl -X POST --data-binary @benchmark.yaml http://127.0.0.1:8088/v1/runs
HTTP 202
{ "run_id": "svc-demo-20261203-005830", "trials": 9, "concurrency": 3 }

# a YAML that carries a platform setting
HTTP 400
{ "error": "Invalid benchmark YAML: unknown key 'flink-conf' (line 5).
            Allowed here: [retry, max-concurrency, name]" }

# the platform's container runtime is down
HTTP 503
{ "error": "The platform's container runtime is not available: Docker is not running." }`,
        },
        fail: L(
          "A problem with the YAML is the user's to fix and returns 400. A platform that cannot run trials returns 503. In both cases no job is started.",
          "YAML 的问题由用户修正，返回 400。平台无法运行 trial 时返回 503。两种情况都不会启动作业。"
        ),
        code: ["src/main/java/io/sof/service/RunService.java", "src/main/java/io/sof/spec/Specs.java", "src/main/java/io/sof/service/HttpService.java"],
      },
      {
        id: "compile",
        layer: "platform",
        title: L("Compile into a job", "编译成作业"),
        summary: L("The composer merges the YAML with the platform config and produces a Flink job.", "编译器把 YAML 和平台配置合并，生成 Flink 作业。"),
        nodes: ["service", "compiler"],
        edges: ["service-compiler"],
        what: [
          L("It reads every task directory and expands tasks × agents × attempts: 3 × 3 × 1 = 9 trials.", "读取每个 task 目录，展开 tasks × agents × attempts：3 × 3 × 1 = 9 个 trial。"),
          L("Each trial gets the resources its task declares, capped by the platform.", "每个 trial 获得 task 声明的资源，但不超过平台上限。"),
          L("Parallelism is min(platform cap 4, user cap 3, 9 trials) = 3.", "并行度是 min(平台上限 4, 用户上限 3, 9 个 trial) = 3。"),
          L("Missing tables are created at the sink, then the job graph is built: a trial source feeding a sink.", "在 sink 位置创建缺少的表，然后构建作业图：一个 trial source 接一个 sink。"),
        ],
        sample: {
          label: L("Output of the CLI, and one of the nine trial specs", "命令行输出，以及九个 trial 规格之一"),
          code: `Run poc-demo-20261203-005907: 3 tasks x 3 agents x 1 attempts = 9 trials, 3 at a time

{
  "trialId": "fix-script.mini.mock-good.a1",
  "taskId": "fix-script",
  "hasDockerfile": true,
  "workdir": "/app",
  "cpus": 1.0,
  "memoryMb": 512,
  "agentTimeoutSec": 120,
  "verifierTimeoutSec": 60,
  "agentName": "mini",
  "model": "mock-good",
  "endpoint": "http://sof-mock-llm:8000/v1",
  "attempt": 1
}`,
        },
        fail: L("Compilation errors are reported to the user like validation errors.", "编译阶段的错误和校验错误一样报告给用户。"),
        code: ["src/main/java/io/sof/compile/Composer.java", "src/main/java/io/sof/task/TaskLoader.java", "conf/platform.yaml"],
      },
      {
        id: "launch",
        layer: "platform",
        title: L("Start the Flink job", "启动 Flink 作业"),
        summary: L("The scheduler starts on the JobManager and one reader starts in each slot.", "调度器在 JobManager 上启动，每个 slot 里启动一个 reader。"),
        nodes: ["compiler", "enumerator", "reader", "sink", "k8s"],
        edges: ["compiler-enum", "k8s-tm"],
        what: [
          L("The job has three parallel chains. In each chain the source, the sink writer and the sink committer are fused into one task.", "作业有三条并行链。每条链里，source、sink writer 和 sink committer 被合并成一个 task。"),
          L("The chains are connected by forward edges only, so each chain is its own failover region: a failure in one does not restart the others.", "链与链之间只有 forward 连接，所以每条链是独立的 failover region：一条链失败不会重启其他链。"),
          L("The job runs in streaming mode with a bounded source, so results are committed at every checkpoint and not only at the end.", "作业以流模式运行，source 是有界的，所以结果在每次 checkpoint 时提交，而不是只在结束时提交。"),
          L("In production Flink asks Kubernetes for one TaskManager pod per slot. Each pod is a Kata microVM with a TaskManager container and a sandbox container. The MVP runs an embedded MiniCluster.", "生产环境中 Flink 为每个 slot 向 K8s 申请一个 TaskManager pod。每个 pod 是一个 Kata 微虚机，包含 TaskManager 容器和沙箱容器。MVP 运行在进程内的 MiniCluster 上。"),
        ],
        sample: {
          label: L("Flink's own log at job start", "作业启动时 Flink 自己的日志"),
          code: `DefaultExecutionTopology - Built 3 new pipelined regions in 0 ms, total 3 pipelined regions currently.
Source: trials -> lance: Writer -> lance: Committer (1/3)  switched from INITIALIZING to RUNNING.
Source: trials -> lance: Writer -> lance: Committer (2/3)  switched from INITIALIZING to RUNNING.
Source: trials -> lance: Writer -> lance: Committer (3/3)  switched from INITIALIZING to RUNNING.
TrialEnumerator - Trial scheduler started: 9 trials queued, max retries 1`,
        },
        fail: L(
          "If the job cannot start, the run is reported as FAILED. No trial has run and nothing was written.",
          "如果作业无法启动，run 的状态是 FAILED。此时没有 trial 运行过，也没有写入任何数据。"
        ),
        code: ["src/main/java/io/sof/compile/Composer.java", "src/main/java/io/sof/source/TrialSource.java"],
      },
      {
        id: "dispatch",
        layer: "platform",
        title: L("Hand out trials on demand", "按需派发 trial"),
        summary: L("An idle reader asks for work; the scheduler gives it one trial.", "空闲的 reader 请求任务，调度器给它一个 trial。"),
        nodes: ["enumerator", "reader"],
        edges: ["enum-reader"],
        what: [
          L("Each reader sends a split request when it has nothing to do. The scheduler takes the next trial from its queue and assigns it to that reader.", "每个 reader 没事做时发出 split 请求。调度器从队列里取出下一个 trial 派给它。"),
          L("A reader holds one trial at a time, so three trials run concurrently here.", "一个 reader 同时只持有一个 trial，所以这里同时运行三个 trial。"),
          L("Because assignment is pull-based, a reader stuck on a long trial does not hold up trials that could run elsewhere.", "因为是按需派发，被长 trial 占住的 reader 不会耽误可以在别处运行的 trial。"),
          L("In production the scheduler also sets the sandbox image on that reader's pod at this moment, because a pod is created before anyone knows which trial it will run.", "生产环境中，调度器在这一刻还会把那个 reader 所在 pod 的沙箱镜像设置好，因为 pod 创建时还不知道它要运行哪个 trial。"),
        ],
        sample: {
          label: L("Scheduler log of the Desktop run", "桌面那次运行的调度器日志"),
          code: `00:59:10 TrialEnumerator - Trial fix-script.mini.mock-good.a1 assigned to reader 1
00:59:10 TrialEnumerator - Trial fix-script.mini.mock-sloppy.a1 assigned to reader 2
00:59:10 TrialEnumerator - Trial fix-script.mini.mock-flaky.a1 assigned to reader 0
00:59:11 TrialEnumerator - Trial hello-file.mini.mock-good.a1 assigned to reader 0`,
        },
        fail: L(
          "If a reader fails, trials it received since the last checkpoint return to the front of the queue. Trials it held at the checkpoint are restored into the restarted reader.",
          "如果 reader 失败，它在上一次 checkpoint 之后拿到的 trial 回到队列头部；checkpoint 时已经持有的 trial 会恢复到重启后的 reader 里。"
        ),
        code: ["src/main/java/io/sof/source/TrialEnumerator.java", "src/main/java/io/sof/source/TrialReader.java"],
      },
      {
        id: "sandbox",
        layer: "platform",
        title: L("Start the sandbox", "启动沙箱"),
        summary: L("A fresh container with the task's image and the trial's resource budget becomes the sandbox.", "一个带有 task 镜像和 trial 资源预算的全新容器成为沙箱。"),
        nodes: ["reader", "driver", "sandbox", "registry"],
        edges: ["reader-driver", "driver-sandbox", "registry-sandbox"],
        what: [
          L("In the MVP the driver removes any container left by an interrupted execution, pulls the image or builds it once per content hash of `environment/`, and starts a Docker container with the trial's CPU and memory limits.", "MVP 里，driver 先清理被打断的执行留下的容器，拉取镜像或按 `environment/` 的内容哈希只构建一次，再按 trial 的 CPU 和内存限额启动一个 Docker 容器。"),
          L("In production nothing is started by hand: the sandbox is the second container of the TaskManager pod. The kubelet restarts it with the trial's image, which gives a clean file system, and Kubernetes enforces the limits from the pod template.", "生产环境中不需要手动启动任何东西：沙箱是 TaskManager pod 里的第二个容器。kubelet 用 trial 的镜像重启它，得到干净的文件系统，K8s 按 pod template 执行限额。"),
          L("The reader then reaches the sandbox through a small runner inside it, over a socket on a shared volume.", "之后 reader 通过沙箱里的一个小 runner 程序和它通信，走共享卷上的 socket。"),
          L("Each phase emits an event record, so data flows out while the trial is still running.", "每进入一个阶段发出一条事件记录，所以 trial 运行期间就有数据流出。"),
        ],
        sample: {
          label: L("Commands the MVP's Docker runtime issues for one trial", "MVP 的 Docker 运行时为一个 trial 发出的命令"),
          code: `docker ps -aq --filter label=sof.trial=<run>/<trial>     # leftovers of an interrupted execution

docker build -q -t sof-task/fix-script:6c33f79357fd examples/tasks/fix-script/environment

docker run -d --name sof-694c2ba6 --network sof-poc --cpus 1.0 --memory 512m \\
  --label sof.run=<run> --label sof.trial=<run>/<trial> \\
  sof-task/fix-script:6c33f79357fd sleep infinity`,
        },
        fail: L(
          "An image that cannot be pulled or built, or a container that cannot start, ends the execution with ENV_ERROR. It is written as a result row and retried if the retry policy says so.",
          "镜像无法拉取或构建、容器无法启动时，这次执行以 ENV_ERROR 结束。它会作为一行结果写入，并按重试策略决定是否重试。"
        ),
        code: ["src/main/java/io/sof/driver/NativeTrialDriver.java", "src/main/java/io/sof/sandbox/DockerSandboxRuntime.java"],
      },
      {
        id: "agent",
        layer: "platform",
        title: L("Run the agent", "运行 agent"),
        summary: L("The agent loops inside the container: ask the model, run a command, record the step.", "agent 在容器里循环：请求模型、执行命令、记录步骤。"),
        nodes: ["sandbox", "llm"],
        edges: ["sandbox-llm"],
        what: [
          L("The adapter copies the agent and the task instruction into the container and starts the agent with the model endpoint of this trial.", "适配把 agent 和 task 说明拷进容器，并用本次 trial 的模型地址启动 agent。"),
          L("The agent calls the OpenAI-compatible endpoint, runs the bash command the model asks for, and feeds the output back.", "agent 请求 OpenAI 兼容的端点，执行模型要求的 bash 命令，再把输出送回给模型。"),
          L("After every step it rewrites `/logs/agent/trajectory.json` in ATIF v1.8, so a partial trajectory exists even if the trial is cut short.", "每一步之后它都重写 `/logs/agent/trajectory.json`（ATIF v1.8），所以即使 trial 中途被打断，也有部分轨迹。"),
          L("The agent timeout from `task.toml` is enforced inside the container.", "`task.toml` 里的 agent 超时在容器内部执行。"),
        ],
        sample: {
          label: L("One ATIF step of trial fix-script / mock-good, rebuilt from the trajectory_steps table", "trial fix-script / mock-good 的一个 ATIF step，由 trajectory_steps 表还原"),
          gen: "atifStep",
        },
        fail: L(
          "A timeout ends as AGENT_TIMEOUT and a crash as AGENT_ERROR; both are still verified, because the agent may have changed the sandbox. An HTTP 429 from the model ends as RATE_LIMITED, which is retryable.",
          "超时记为 AGENT_TIMEOUT，崩溃记为 AGENT_ERROR；两者仍然会执行 verify，因为 agent 可能已经改动了沙箱。模型返回 HTTP 429 时记为 RATE_LIMITED，可以重试。"
        ),
        code: ["src/main/resources/agents/mini/agent.py", "src/main/java/io/sof/driver/MiniAgentAdapter.java", "poc/mock-llm/server.py"],
      },
      {
        id: "verify",
        layer: "platform",
        title: L("Verify", "验证"),
        summary: L("The task's tests run in the same container and produce the reward.", "task 的测试在同一个容器里运行，产出 reward。"),
        nodes: ["driver", "sandbox"],
        edges: ["driver-sandbox"],
        what: [
          L("`tests/` is copied into the container only after the agent has finished, so the agent never sees the tests.", "agent 结束之后才把 `tests/` 拷进容器，所以 agent 看不到测试。"),
          L("`tests/test.sh` runs with the verifier timeout and writes `/logs/verifier/reward.json` or `reward.txt`.", "`tests/test.sh` 在 verifier 超时限制内运行，写出 `/logs/verifier/reward.json` 或 `reward.txt`。"),
          L("Run and verify are two phases but one container: the tests check the state the agent left behind.", "run 和 verify 是两个阶段，但在同一个容器里：测试检查的是 agent 留下的状态。"),
        ],
        sample: {
          label: L("The test of task fix-script, and what the driver reads back", "task fix-script 的测试，以及 driver 读回的内容"),
          code: `# examples/tasks/fix-script/tests/test.sh
mkdir -p /logs/verifier
if [ "$(python3 /app/sum.py 2 3 2>/dev/null)" = "5" ] && [ "$(python3 /app/sum.py 10 -4 2>/dev/null)" = "6" ]; then
  echo 1 > /logs/verifier/reward.txt
else
  echo 0 > /logs/verifier/reward.txt
fi

# /logs/verifier/reward.txt
1`,
        },
        fail: L("If the tests produce no reward, the execution ends as VERIFIER_ERROR.", "如果测试没有产出 reward，这次执行记为 VERIFIER_ERROR。"),
        code: ["src/main/java/io/sof/driver/NativeTrialDriver.java", "examples/tasks/fix-script/tests/test.sh"],
      },
      {
        id: "collect",
        layer: "platform",
        title: L("Collect the trajectory", "采集轨迹"),
        summary: L("The driver takes the logs out, turns the trajectory into records and destroys the sandbox.", "driver 取出日志，把轨迹转成记录，然后销毁沙箱。"),
        nodes: ["sandbox", "driver", "reader"],
        edges: ["driver-sandbox", "reader-driver"],
        what: [
          L("`/logs` is taken out of the sandbox: the ATIF trajectory, the verifier output and the reward. In production it is a shared volume that the reader reads directly.", "从沙箱里取出 `/logs`：ATIF 轨迹、verifier 输出和 reward。生产环境中它是共享卷，reader 直接读取。"),
          L("Every ATIF step becomes one step record. The trial result becomes one result record that also carries the full ATIF document.", "每个 ATIF step 变成一条 step 记录。trial 结果变成一条 result 记录，其中包含完整的 ATIF 文档。"),
          L("The sandbox is discarded whatever the outcome.", "无论结果如何，沙箱都会被丢弃。"),
          L("The result record is always the last record of an execution.", "result 记录一定是一次执行的最后一条记录。"),
        ],
        sample: {
          label: L("The result row and the phase events of execution 694c2ba6, from the tables", "执行 694c2ba6 的结果行和阶段事件，来自结果表"),
          gen: "resultRow",
        },
        fail: L("If collection fails, the execution still ends with a result record that says what went wrong.", "即使采集失败，这次执行仍然以一条说明原因的 result 记录结束。"),
        code: ["src/main/java/io/sof/driver/NativeTrialDriver.java"],
      },
      {
        id: "commit",
        layer: "platform",
        title: L("Commit to the tables", "提交入表"),
        summary: L("The sink writes at each checkpoint and makes the rows visible when the checkpoint completes.", "sink 在每次 checkpoint 时写入，checkpoint 完成后这些行才可见。"),
        nodes: ["reader", "sink", "tables"],
        edges: ["reader-sink", "sink-tables"],
        what: [
          L("Records go from the reader to the sink writer in the same task, which buffers them per table.", "记录在同一个 task 里从 reader 传给 sink writer，writer 按表缓冲。"),
          L("At a checkpoint the writer turns each buffer into a Lance fragment. The data files exist but belong to no table version yet.", "checkpoint 时 writer 把每个缓冲写成一个 Lance fragment。数据文件已经存在，但还不属于任何表版本。"),
          L("When the checkpoint completes, the committer appends the fragments as a new version. Readers of the table see all of a batch or none of it.", "checkpoint 完成后，committer 把这些 fragment 追加为一个新版本。读表的人要么看到整批，要么看不到。"),
          L("Each chain commits on its own. In this run three committers each produced their own table versions.", "每条链各自提交。这次运行里三个 committer 各自产生了表版本。"),
        ],
        sample: {
          label: L("Sink log of the Desktop run", "桌面那次运行的 sink 日志"),
          code: `00:59:15 LanceSink - Committed 3 rows to trial_executions (version 2)
00:59:15 LanceSink - Committed 3 rows to trial_executions (version 3)
00:59:15 LanceSink - Committed 3 rows to trial_executions (version 4)
00:59:16 LanceSink - Committed 1 rows to trial_executions (version 5)
00:59:16 LanceSink - Committed 1 rows to trial_executions (version 6)
00:59:16 LanceSink - Committed 1 rows to trial_executions (version 7)`,
        },
        fail: L(
          "Rows that were not yet committed are discarded when the task restarts, and the trial runs again. Rows already committed stay; the rerun gets a new execution id.",
          "task 重启时，尚未提交的行被丢弃，trial 重新运行。已经提交的行保留；重跑会有新的 execution id。"
        ),
        code: ["src/main/java/io/sof/sink/LanceSink.java", "src/main/java/io/sof/sink/LanceTables.java"],
      },
      {
        id: "report",
        layer: "platform",
        title: L("Report, then retry or move on", "上报终态，重试或继续"),
        summary: L("The reader tells the scheduler how the trial ended and asks for the next one.", "reader 把 trial 的终态告诉调度器，并请求下一个。"),
        nodes: ["reader", "enumerator"],
        edges: ["enum-reader"],
        what: [
          L("Once the result record has gone downstream, the reader sends the terminal status to the scheduler. The event carries the trial itself.", "result 记录发往下游之后，reader 把终态发给调度器。事件里带着 trial 本身。"),
          L("A retryable status with retries left puts the trial back into the queue. Otherwise the trial counts as finished.", "终态可重试且还有重试次数时，trial 重新入队；否则 trial 算完成。"),
          L("Here `mock-flaky` answers HTTP 429 to the first request of every trial. Each of its three trials ended as RATE_LIMITED once and succeeded on the retry.", "这里 `mock-flaky` 对每个 trial 的第一个请求返回 HTTP 429。它的三个 trial 各有一次以 RATE_LIMITED 结束，重试后成功。"),
          L("Both executions of a retried trial are kept as rows.", "重试过的 trial，两次执行都保留为行。"),
        ],
        sample: {
          label: L("Scheduler log of the Desktop run", "桌面那次运行的调度器日志"),
          code: `00:59:11 TrialEnumerator - Trial fix-script.mini.mock-flaky.a1 ended with RATE_LIMITED (execution 3af24c61); retry 1/1 queued
00:59:11 TrialEnumerator - Trial fix-script.mini.mock-good.a1 finished with COMPLETED (execution 694c2ba6); 1 finished, 6 queued
00:59:14 TrialEnumerator - Trial fix-script.mini.mock-flaky.a1 assigned to reader 1`,
        },
        fail: L(
          "When the retries are used up, the last status stands as the trial's result. The run continues with the other trials.",
          "重试次数用完后，最后一次的终态就是这个 trial 的结果。run 继续处理其他 trial。"
        ),
        code: ["src/main/java/io/sof/source/TrialReader.java", "src/main/java/io/sof/source/TrialEnumerator.java"],
      },
      {
        id: "finish",
        layer: "user",
        title: L("Finish and query", "结束与查询"),
        summary: L("The run ends when nothing is queued or running; the user reads the tables.", "没有排队和运行中的 trial 时 run 结束；用户读取结果表。"),
        nodes: ["enumerator", "tables", "yaml"],
        edges: [],
        what: [
          L("The scheduler ends the run when the queue is empty and every reader is idle. The readers finish, a last checkpoint commits what is left, and the job ends.", "队列为空且所有 reader 空闲时，调度器结束 run。reader 结束，最后一次 checkpoint 提交剩余的数据，作业结束。"),
          L("In production the TaskManager pods are released once they are idle.", "生产环境中，TaskManager pod 空闲后被释放。"),
          L("The user polls the status endpoint or queries the tables directly. This run took about 10 seconds.", "用户轮询状态接口，或直接查询结果表。这次运行用时约 10 秒。"),
        ],
        sample: {
          label: L("End of the run, as the scheduler and the status endpoint report it", "调度器日志和状态接口报告的运行结束"),
          code: `00:59:16 TrialEnumerator - All trials done: 9 finished, 3 retries

GET /v1/runs/<run_id>
{
  "state": "FINISHED",
  "trials_total": 9,
  "trials_with_results": 9,
  "executions_by_status": { "RATE_LIMITED": 3, "COMPLETED": 9 }
}`,
        },
        fail: L(
          "If the job fails for good, the state is FAILED. Everything committed before the failure is still in the tables.",
          "如果作业最终失败，状态是 FAILED。失败之前已经提交的内容仍然在表里。"
        ),
        code: ["src/main/java/io/sof/source/TrialEnumerator.java", "src/main/java/io/sof/cli/Main.java"],
      },
    ],
  };

  // ---------------------------------------------------------------- failures
  const faults = {
    title: L("What a failure costs", "一次故障的代价"),
    intro: L(
      "Flink guarantees that the queue and the results are recoverable: an unfinished trial always runs again and a finished one is written once. It does not keep a running trial alive. Pick a failure to see how far it spreads.",
      "Flink 保证队列和结果可恢复：没跑完的 trial 一定会重跑，跑完的只写一次。但它不会让运行中的 trial 继续存活。选择一种故障，看它波及多大范围。"
    ),
    labels: {
      flink: L("What Flink does", "Flink 的行为"),
      impact: L("Impact on trials", "对 trial 的影响"),
      evidence: L("Evidence", "依据"),
    },
    chainStates: {
      run: L("keeps running", "继续运行"),
      restart: L("restarts, its trial reruns", "重启，trial 重跑"),
      data: L("trial recorded as a result", "trial 记为一条结果"),
    },
    podNames: [L("TaskManager pod 1", "TaskManager pod 1"), L("TaskManager pod 2", "TaskManager pod 2"), L("TaskManager pod 3", "TaskManager pod 3")],
    chainWord: L("chain", "链"),
    note: L(
      "In every case the data stays correct. What is lost is the time and tokens the interrupted trials had already spent. A planned second phase keeps sandboxes alive across task restarts and lets the restarted reader adopt them.",
      "任何情况下数据都不会错。损失的是被打断的 trial 已经花掉的时间和 token。计划中的第二阶段让沙箱在 task 重启后继续存活，由重启后的 reader 接管。"
    ),
    scenarios: [
      {
        title: L("A trial fails internally", "trial 内部失败"),
        sub: L("timeout, sandbox crash, failed tests", "超时、沙箱崩溃、测试失败"),
        chains: ["run", "data", "run"],
        flink: L("Nothing. The reader does not throw, so Flink never sees a failure.", "什么都不做。reader 不抛异常，Flink 看不到故障。"),
        impact: L("The outcome is written as a result row and retried if the policy allows.", "结果作为一行写入，策略允许时重试。"),
        status: "verified",
        evidence: L(
          "With Docker stopped, 12 trials each ended as ENV_ERROR, were retried once, and the job finished normally with 24 execution rows.",
          "停掉 Docker 后，12 个 trial 各自以 ENV_ERROR 结束并重试一次，作业正常结束，共 24 行执行记录。"
        ),
      },
      {
        title: L("The task of one chain fails", "一条链的 task 失败"),
        sub: L("an exception in a reader or a sink", "reader 或 sink 里的异常"),
        chains: ["run", "restart", "run"],
        flink: L("Restarts the failover region of that chain, which is one task.", "只重启那条链所在的 failover region，也就是一个 task。"),
        impact: L("One trial reruns. The other chains and their trials are not touched.", "一个 trial 重跑。其他链和它们的 trial 不受影响。"),
        status: "verified",
        evidence: L(
          "Fault injection in the MVP. Flink logged \"1 tasks will be restarted to recover the failed task\"; the other two chains stayed RUNNING throughout.",
          "MVP 里的故障注入。Flink 日志为“1 tasks will be restarted to recover the failed task”；另外两条链全程保持 RUNNING。"
        ),
      },
      {
        title: L("A TaskManager pod is lost", "一个 TaskManager pod 丢失"),
        sub: L("node drain, out of memory", "节点下线、内存不足"),
        chains: ["run", "restart", "run"],
        lostPod: 1,
        flink: L("Restarts the one chain that ran on it and requests a new pod.", "重启运行在它上面的那一条链，并申请新的 pod。"),
        impact: L("One trial reruns; its sandbox went down with the pod. With one slot per TaskManager, a lost pod never costs more than one trial.", "一个 trial 重跑；它的沙箱已随 pod 消失。一个 TaskManager 只有一个 slot，所以丢一个 pod 最多损失一个 trial。"),
        status: "design",
        evidence: L("Follows from the previous case and from one slot per TaskManager. Not exercised: the MVP runs in one process.", "由上一种情况和“一个 TaskManager 一个 slot”推出。没有验证：MVP 运行在单个进程里。"),
      },
      {
        title: L("A job-wide failure", "全局性故障"),
        sub: L("JobManager failover, repeated checkpoint failures, a scheduler bug", "JobManager 切换、checkpoint 连续失败、调度器缺陷"),
        chains: ["restart", "restart", "restart"],
        flink: L("Restarts every task from the last checkpoint.", "所有 task 从最近的 checkpoint 重启。"),
        impact: L("Every trial that was running reruns. This is the real exposure of the first phase.", "所有运行中的 trial 重跑。这是第一阶段真正的风险。"),
        status: "design",
        evidence: L("Based on how Flink recovers streaming jobs. Not exercised and not checked against the documentation.", "基于 Flink 流作业的恢复机制推断。没有验证，也没有对照文档核实。"),
      },
    ],
  };

  // ---------------------------------------------------------------- MVP
  const mvp = {
    title: L("The local MVP", "本地 MVP"),
    intro: L(
      "The MVP runs the whole path on one laptop under three constraints: CPU only; plain Docker with no isolation; one YAML that runs an agent against a mock LLM endpoint and stores the ATIF trajectories as Lance tables on the Desktop.",
      "MVP 在一台笔记本上跑通整条链路，有三个约束：只用 CPU；容器只用 Docker，不做隔离；一份 YAML 运行 agent，请求 mock LLM 端点，把 ATIF 轨迹以 Lance 表的形式存到桌面。"
    ),
    flowTitle: L("What ran", "运行的链路"),
    flow: [
      L("benchmark.yaml", "benchmark.yaml"),
      L("bin/sof run", "bin/sof run"),
      L("Flink job on a MiniCluster", "MiniCluster 上的 Flink 作业"),
      L("Docker container per trial", "每个 trial 一个 Docker 容器"),
      L("mini agent ⇄ mock LLM", "mini agent ⇄ mock LLM"),
      L("tests/test.sh", "tests/test.sh"),
      L("3 Lance tables on the Desktop", "桌面上的 3 张 Lance 表"),
    ],
    numbersTitle: L("The example run in numbers", "示例运行的数字"),
    numbers: [
      { value: "9", label: L("trials: 3 tasks × 3 mock models", "个 trial：3 个 task × 3 个 mock 模型") },
      { value: "12", label: L("executions: 3 trials retried after HTTP 429", "次执行：3 个 trial 因 HTTP 429 重试") },
      { value: "53", label: L("ATIF steps in trajectory_steps", "个 ATIF step 写入 trajectory_steps") },
      { value: "57", label: L("phase events in trial_events", "条阶段事件写入 trial_events") },
      { value: "3", label: L("trials at a time, in 3 independent chains", "个 trial 同时运行，分属 3 条独立的链") },
      { value: "~10 s", label: L("from submit to finished", "从提交到结束") },
    ],
    modelsTitle: L("The three mock models", "三个 mock 模型"),
    models: [
      { name: "mock-good", behaviour: L("solves every task", "每个 task 都做对"), result: L("reward 1.0", "reward 1.0") },
      { name: "mock-sloppy", behaviour: L("makes one plausible mistake per task", "每个 task 犯一个看似合理的错"), result: L("reward 0.0", "reward 0.0") },
      {
        name: "mock-flaky",
        behaviour: L("answers HTTP 429 to the first request of every trial", "对每个 trial 的第一个请求返回 HTTP 429"),
        result: L("RATE_LIMITED, then reward 1.0 on the retry", "先 RATE_LIMITED，重试后 reward 1.0"),
      },
    ],
    tasksTitle: L("What was completed", "完成了哪些任务"),
    tasksIntro: L("Click an item to see how it was checked.", "点击条目，查看它是怎么验证的。"),
    tasks: [
      {
        title: L("YAML spec and validation", "YAML 规范与校验"),
        detail: L(
          "A YAML that carries a platform key such as `flink-conf` is rejected with the list of allowed keys. Missing task files and duplicate names are reported at submit time.",
          "带有平台键（例如 `flink-conf`）的 YAML 会被拒绝，并列出允许的键。task 文件缺失和重名在提交时报告。"
        ),
      },
      {
        title: L("Composer: YAML to Flink job", "编译器：YAML 到 Flink 作业"),
        detail: L(
          "3 tasks × 3 models × 1 attempt expanded to 9 trials. Parallelism came out as min(platform cap 4, user cap 3, 9 trials) = 3. Missing tables were created before the job started.",
          "3 个 task × 3 个模型 × 1 次展开为 9 个 trial。并行度为 min(平台上限 4, 用户上限 3, 9 个 trial) = 3。缺少的表在作业启动前创建。"
        ),
      },
      {
        title: L("Trial scheduler on the JobManager", "JobManager 上的 trial 调度器"),
        detail: L(
          "Pull-based dispatch, retries and completion detection, with the queue in Flink checkpoints. In a run without Docker, 12 trials each failed, were retried once, and the job still ended normally.",
          "按需派发、重试和结束判定，队列随 Flink checkpoint 持久化。在没有 Docker 的一次运行里，12 个 trial 各自失败并重试一次，作业仍然正常结束。"
        ),
      },
      {
        title: L("Trial reader in the TaskManager", "TaskManager 里的 trial reader"),
        detail: L(
          "One trial per reader. In the fault-injection run the interrupted trial was restored from the reader's checkpointed state and ran again under a new execution id.",
          "每个 reader 同时一个 trial。在故障注入的运行里，被打断的 trial 从 reader 的 checkpoint 状态恢复，并以新的 execution id 重新运行。"
        ),
      },
      {
        title: L("Docker sandbox runtime", "Docker 沙箱运行时"),
        detail: L(
          "One task used a prebuilt image and two used a Dockerfile, built once per content hash. CPU and memory limits were applied, timeouts ran inside the container, and no container was left behind after any run.",
          "一个 task 用预构建镜像，两个用 Dockerfile（按内容哈希只构建一次）。CPU 和内存限额生效，超时在容器内执行，每次运行后都没有残留容器。"
        ),
      },
      {
        title: L("Trial lifecycle and the mini agent", "trial 生命周期与 mini agent"),
        detail: L(
          "Each trial went through ENV_STARTING, AGENT_SETUP, AGENT_RUNNING, VERIFYING and UPLOADING. The agent wrote ATIF v1.8 with tool calls, real command output and token counts.",
          "每个 trial 依次经过 ENV_STARTING、AGENT_SETUP、AGENT_RUNNING、VERIFYING、UPLOADING。agent 写出的 ATIF v1.8 包含工具调用、真实的命令输出和 token 数。"
        ),
      },
      {
        title: L("Mock LLM endpoint", "mock LLM 端点"),
        detail: L(
          "An OpenAI-compatible chat-completions endpoint in a container on the same Docker network, with three scripted models. Rewards came out as 1.0, 0.0, and 1.0 after a retry.",
          "一个 OpenAI 兼容的 chat-completions 端点，运行在同一个 Docker 网络里的容器中，内置三个按脚本应答的模型。reward 分别是 1.0、0.0，以及重试后的 1.0。"
        ),
      },
      {
        title: L("Lance sink with two-phase commit", "两阶段提交的 Lance sink"),
        detail: L(
          "Fragments are written at each checkpoint and appended as a table version when the checkpoint completes. Four parallel committers committed at the same time without conflicts or lost rows.",
          "每次 checkpoint 时写出 fragment，checkpoint 完成后追加为表版本。四个并行的 committer 同时提交，没有冲突，也没有丢行。"
        ),
      },
      {
        title: L("ATIF stored as Lance tables on the Desktop", "ATIF 以 Lance 表的形式存到桌面"),
        detail: L(
          "`~/Desktop/agent-eval-lance` holds 12 executions, 53 trajectory steps and 57 events, plus the raw `trajectory.json` of every execution. The browser below shows exactly these rows.",
          "`~/Desktop/agent-eval-lance` 里有 12 次执行、53 个轨迹步骤和 57 条事件，以及每次执行的原始 `trajectory.json`。下面的浏览器展示的就是这些行。"
        ),
      },
      {
        title: L("YAML service and command line", "YAML 服务与命令行"),
        detail: L(
          "`POST /v1/runs` returned a run id; `GET /v1/runs/{id}` went from RUNNING to FINISHED with 9 of 9 trials. A bad YAML returned 400 and a stopped Docker returned 503.",
          "`POST /v1/runs` 返回 run id；`GET /v1/runs/{id}` 从 RUNNING 变为 FINISHED，9 个 trial 都有结果。错误的 YAML 返回 400，Docker 停止时返回 503。"
        ),
      },
      {
        title: L("Independent failure domains", "相互独立的故障域"),
        detail: L(
          "With parallelism 3 Flink built 3 pipelined regions. An injected failure in one reader restarted 1 task; the other two chains kept running and the interrupted trial ran again.",
          "并行度为 3 时 Flink 建了 3 个 pipelined region。在一个 reader 里注入故障后只重启了 1 个 task；另外两条链继续运行，被打断的 trial 重新运行。"
        ),
      },
    ],
    notCoveredTitle: L("Not covered by the MVP", "MVP 没有覆盖的部分"),
    notCovered: [
      L("Kubernetes, Kata, the two-container TaskManager pod and GPUs.", "Kubernetes、Kata、双容器 TaskManager pod 和 GPU。"),
      L("Loss of a TaskManager process and JobManager failover.", "TaskManager 进程丢失和 JobManager 故障切换。"),
      L("Network isolation, credential isolation and the LLM gateway.", "网络隔离、凭据隔离和 LLM 网关。"),
      L("Real agents and real models.", "真实的 agent 和真实的模型。"),
      L("Concurrency groups, image affinity, a cancel endpoint, commit deduplication in the sink.", "并发组、镜像亲和、取消接口、sink 的提交去重。"),
      L("Scale: concurrency was in single digits.", "规模：并发只有个位数。"),
    ],
    compareTitle: L("MVP versus production", "MVP 与生产环境的对应"),
    compareCols: [L("Aspect", "方面"), L("Local MVP", "本地 MVP"), L("Production", "生产环境")],
    compare: [
      [L("Flink cluster", "Flink 集群"), L("Embedded MiniCluster", "进程内的 MiniCluster"), L("Application cluster on Kubernetes with JobManager HA", "K8s 上的 Application 集群，JobManager 高可用")],
      [L("TaskManager", "TaskManager"), L("A local JVM with several slots", "本机 JVM，多个 slot"), L("A Kata microVM pod with two containers and one slot", "Kata 微虚机 pod，两个容器，一个 slot")],
      [L("Sandbox", "沙箱"), L("A local Docker container per trial", "每个 trial 一个本机 Docker 容器"), L("The pod's second container, started by Kubernetes and Kata", "pod 里的第二个容器，由 K8s 和 Kata 拉起")],
      [L("Resource limits", "资源限额"), L("Docker enforces them", "由 Docker 直接限额"), L("Resources of the sandbox container in the pod template", "pod template 里沙箱容器的资源")],
      [L("LLM endpoint", "LLM 端点"), L("A mock container", "mock 容器"), L("Real endpoints behind an LLM gateway", "真实端点，经 LLM 网关")],
      [L("Sink", "Sink"), L("Lance tables in a local directory", "本地目录里的 Lance 表"), L("Lance, Paimon or Iceberg on object storage", "对象存储上的 Lance、Paimon 或 Iceberg")],
      [L("YAML service", "YAML 服务"), L("One process, runs kept in memory", "单进程，run 列表在内存里"), L("Stateless replicas behind the Kubernetes Operator", "无状态多副本，经 Kubernetes Operator 提交")],
    ],
    compareNote: L(
      "The job graph, the source, the sink, the driver, the agent and the table schemas are the same code on both sides.",
      "作业图、source、sink、driver、agent 和表结构，在两边是同一份代码。"
    ),
    browserTitle: L("Browse the real output", "浏览真实产出"),
    browserIntro: L(
      "These rows were exported from the Lance tables of the Desktop run. Pick an execution to see its phases and its ATIF steps.",
      "这些行导出自桌面那次运行的 Lance 表。选择一次执行，查看它的阶段和 ATIF step。"
    ),
    browser: {
      all: L("All models", "全部模型"),
      cols: {
        task: L("Task · model", "Task · 模型"),
        execution: L("Execution", "执行"),
        status: L("Status", "状态"),
        reward: L("Reward", "Reward"),
        steps: L("Steps", "步数"),
        tokens: L("Tokens", "Token"),
        duration: L("Duration", "用时"),
      },
      phases: L("Phases", "阶段"),
      trajectory: L("ATIF steps", "ATIF step"),
      command: L("bash", "bash"),
      output: L("output", "输出"),
      tokens: L("tokens", "token"),
      noSteps: L("No steps.", "没有 step。"),
      retryOf: L("retry", "重试"),
    },
    runTitle: L("Run it yourself", "自己运行一次"),
    runIntro: L(
      "Needs Docker, JDK 17 and Maven. Start the mock endpoint, run the example, look at the tables.",
      "需要 Docker、JDK 17 和 Maven。启动 mock 端点，运行示例，查看结果表。"
    ),
    runCode: `poc/mock-llm/start.sh
bin/sof run examples/benchmark.yaml
bin/sof show ~/Desktop/agent-eval-lance
poc/mock-llm/stop.sh`,
  };

  // ---------------------------------------------------------------- next
  const next = {
    title: L("What comes next", "下一步"),
    roadmapTitle: L("Milestones", "里程碑"),
    roadmap: [
      {
        name: L("M0 · Local MVP", "M0 · 本地 MVP"),
        state: "done",
        body: L("One YAML produces Lance tables on a laptop.", "一份 YAML 在笔记本上跑出 Lance 表。"),
      },
      {
        name: L("M1 · Cluster MVP", "M1 · 集群 MVP"),
        state: "todo",
        body: L(
          "The same code on Flink on Kubernetes: two-container TaskManager pods on Kata, the runner, image setting by the scheduler, one CPU resource class and a sink on object storage.",
          "同一套代码部署到 K8s 上的 Flink：基于 Kata 的双容器 TaskManager pod、runner、调度器设置镜像，一个 CPU 资源类，sink 在对象存储上。"
        ),
      },
      {
        name: L("M2 · Platform features", "M2 · 平台能力"),
        state: "todo",
        body: L(
          "More resource classes including GPU, the LLM gateway, network isolation, image prebuilding, concurrency groups and real agents.",
          "更多资源类（含 GPU）、LLM 网关、网络隔离、镜像预构建、并发组和真实 agent。"
        ),
      },
      {
        name: L("M3 · Trials survive restarts", "M3 · trial 不随重启丢失"),
        state: "todo",
        body: L(
          "Restarted readers adopt sandboxes that are still running, so that a JobManager failover does not rerun trials.",
          "重启后的 reader 接管仍在运行的沙箱，使 JobManager 切换不再导致 trial 重跑。"
        ),
      },
    ],
    questionsTitle: L("To confirm with the container team", "需要容器团队确认"),
    questionsIntro: L(
      "TaskManagers already run on Kata. The new parts are a second container in the pod and changing its image while the pod runs.",
      "TaskManager 已经基于 Kata。新的用法是在 pod 里放第二个容器，并在 pod 运行期间修改它的镜像。"
    ),
    questions: [
      L("Under Kata, does changing the image of a container in a running pod restart that container with the new image?", "Kata 下修改运行中 pod 的容器镜像后，那个容器是否会用新镜像重启？"),
      L("Does the cluster's admission policy let Flink's JobManager modify the pods it created?", "集群的准入策略是否允许 Flink 的 JobManager 修改它创建的 pod？"),
      L("What is the fixed overhead of one Kata pod (VM memory, start-up time) and its size limit? There is one pod per concurrent trial.", "单个 Kata pod 的固定开销（虚机内存、启动时间）和规格上限是多少？每个并发 trial 一个 pod。"),
      L("Can a GPU be passed into the Kata microVM?", "GPU 能否透传进 Kata 微虚机？"),
      L("May an init container set per-user firewall rules inside the pod, to keep the sandbox away from the TaskManager's ports?", "pod 内能否由 init 容器设置按用户区分的防火墙规则，让沙箱访问不到 TaskManager 的端口？"),
      L("How do pods reach the image registry and the model endpoints, and is NetworkPolicy available?", "pod 通过什么网络路径访问镜像仓库和模型端点，NetworkPolicy 是否可用？"),
    ],
    docLink: L("Read the full design document", "阅读完整的设计文档"),
  };

  window.SOF_CONTENT = { ui, hero, yaml, why, layers, diagram, walkthrough, faults, mvp, next };
})();
