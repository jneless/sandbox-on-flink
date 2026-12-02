# sandbox-on-flink

用 Apache Flink 运行 agent benchmark，并把 ATIF 轨迹写入 Lance 表。用户只写一份 YAML；调度、容器和采集都在 Flink 平台内部完成。

- 架构讲解网站：[docs/index.html](docs/index.html)，中英双语，默认英文。
- 设计文档：[docs/design.md](docs/design.md)。
- 本仓库的代码是设计的本地 PoC。

## 架构讲解网站

网站是纯静态页面，不依赖任何外部资源。内容包括分层架构（可点击组件）、一次运行的 12 步交互讲解、故障场景，以及本地 MVP 的完成情况和真实产出。

本地查看：

```bash
python3 -m http.server 4173 --bind 127.0.0.1 --directory docs
```

然后打开 <http://127.0.0.1:4173>。直接双击 `docs/index.html` 也可以。

网站放在 `docs/` 下，所以在仓库设置里把 GitHub Pages 指向 `main` 分支的 `/docs` 目录就能发布。注意 GitHub Pages 发布的页面默认是公开的。

网站里"真实产出"部分的数据来自一次实际运行，由下面的命令从 Lance 表导出，导出时去掉了本机路径和主机名：

```bash
bin/sof export ~/Desktop/agent-eval-lance --run <run_id> | python3 poc/site-data.py > docs/assets/data.js
```

| 文件 | 内容 |
|---|---|
| `docs/index.html` | 页面骨架 |
| `docs/assets/content.js` | 全部双语文案 |
| `docs/assets/app.js` | 渲染和交互 |
| `docs/assets/data.js` | 导出的真实运行数据（生成的，不要手改） |
| `docs/assets/styles.css` | 样式，支持深色模式和手机宽度 |

## PoC 做了什么

```
examples/benchmark.yaml
   -> bin/sof run
   -> Flink 作业（进程内 MiniCluster）:  TrialSource -> LanceSink
        每个 trial:  Docker 容器 -> mini agent -> mock LLM -> tests/test.sh -> trajectory.json
   -> ~/Desktop/agent-eval-lance/
        trial_executions.lance    每次执行一行，含完整的 ATIF 文档
        trajectory_steps.lance    每个 ATIF step 一行
        trial_events.lance        阶段变迁
        _artifacts/               每次执行的原始 trajectory.json 和日志
```

只用 CPU；容器用本机 Docker，不做隔离；LLM 是一个 mock 端点。

## 运行

前提：Docker Desktop 已启动。JDK 17 和 Maven 在 `.tools/` 里，`bin/sof` 会自动使用；没有 `.tools/` 时使用系统的 `java` 和 `mvn`。

启动 mock LLM（同时创建 Docker 网络 `sof-poc`）：

```bash
poc/mock-llm/start.sh
```

运行示例 benchmark：

```bash
bin/sof run examples/benchmark.yaml
```

再次查看 Lance 表里的结果：

```bash
bin/sof show ~/Desktop/agent-eval-lance
```

把三张表导出成 JSON：

```bash
bin/sof export ~/Desktop/agent-eval-lance
```

结束后停掉 mock LLM：

```bash
poc/mock-llm/stop.sh
```

### 以服务方式运行

```bash
bin/sof serve --port 8088
```

```bash
curl -X POST --data-binary @examples/benchmark.yaml http://127.0.0.1:8088/v1/runs
```

```bash
curl http://127.0.0.1:8088/v1/runs/<run_id>
```

通过服务提交时，YAML 里的相对 task 路径相对于服务的启动目录解析。`examples/benchmark.yaml` 里的 `path: tasks` 是相对于文件自身的，直接用 `curl` 提交前需要改成 `examples/tasks`。

## 用户写什么

[examples/benchmark.yaml](examples/benchmark.yaml) 是用户需要写的全部内容：

- `benchmark`：评测哪些 task、哪些 agent 和模型、每个组合重复几次。
- `sink`：ATIF 写到哪里。
- `pipeline`：名字、并发上限、重试策略，都是可选的。

YAML 里出现其他键会被拒绝。task 是 Harbor 格式的目录（`instruction.md`、`task.toml`、`environment/`、`tests/test.sh`），示例在 [examples/tasks](examples/tasks)。

## 平台方管什么

[conf/platform.yaml](conf/platform.yaml) 是平台配置，用户看不到：容器运行时、Docker 网络、默认镜像、沙箱资源上限、并发上限、checkpoint 间隔。

## 示例里的三个 mock 模型

| 模型 | 行为 | 预期结果 |
|---|---|---|
| `mock-good` | 每个 task 都做对 | reward 1 |
| `mock-sloppy` | 每个 task 都犯一个错 | reward 0 |
| `mock-flaky` | 每个 trial 的第一个请求返回 429，之后和 `mock-good` 一样 | 第一次执行 `RATE_LIMITED`，重试后 reward 1 |

## 代码结构

| 路径 | 内容 |
|---|---|
| `src/main/java/io/sof/spec` | 用户 YAML 和平台配置的模型、校验 |
| `src/main/java/io/sof/task` | 读取 Harbor 格式的 task |
| `src/main/java/io/sof/compile` | 把 YAML 编译成 Flink 作业 |
| `src/main/java/io/sof/source` | `TrialSource`：Enumerator 是调度器，Reader 运行 trial |
| `src/main/java/io/sof/driver` | trial 的生命周期和 agent 适配 |
| `src/main/java/io/sof/sandbox` | 沙箱运行时接口和 Docker 实现 |
| `src/main/java/io/sof/sink` | Lance 表结构和两阶段提交的 sink |
| `src/main/java/io/sof/service` | YAML 服务（命令行和 HTTP 共用） |
| `src/main/resources/agents/mini/agent.py` | 内置的 mini agent，写 ATIF v1.8 |
| `poc/mock-llm` | mock 的 OpenAI 兼容端点 |
| `poc/site-data.py` | 把导出的 JSON 转成网站用的 `data.js` |
| `docs/` | 架构讲解网站和设计文档 |

## 读取 Lance 表

Lance 表是目录。PoC 里的读取都通过 Lance 的 Java SDK（`bin/sof show`）。用 Python 读取的写法如下，需要先 `pip install pylance`；这段代码没有在本 PoC 里运行过：

```python
import os
import lance

root = os.path.expanduser("~/Desktop/agent-eval-lance")
executions = lance.dataset(f"{root}/trial_executions.lance").to_table().to_pandas()
steps = lance.dataset(f"{root}/trajectory_steps.lance").to_table().to_pandas()
```

每个 trial 的结果取 `finished_at` 最新的一行；重试过的 trial 会有多行。

## 故障注入（仅用于验证）

设置环境变量 `SOF_POC_FAIL_SUBTASK_ONCE=N` 后，第 N 个 reader 会在它的 agent 运行期间抛一次异常，用来观察一个 task 的失败会波及多大范围：

```bash
SOF_POC_FAIL_SUBTASK_ONCE=1 bin/sof run examples/benchmark.yaml
```

Flink 自身的日志在 `logs/sof.log`。
