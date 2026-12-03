---
title: "使用指南"
---

本指南覆盖 Runtime 和 Run 对象的常见用户流程。

## 创建 Runtime

Runtime 定义一组预热的 Runtime Pods。

```yaml
apiVersion: kruntimes.io/v1alpha1
kind: Runtime
metadata:
  name: bash
spec:
  replicas: 2
  capacity:
    resources:
      runs: 4
  template:
    metadata:
      labels:
        runtime: bash
    spec:
      containers:
        - name: runtime
          image: ghcr.io/kruntimes/bash-runtime:0.0.5
          imagePullPolicy: IfNotPresent
          ports:
            - containerPort: 19091
```

重要字段：

- `spec.replicas`：Runtime Pods 数量。
- `spec.capacity.resources.runs`：每个 Runtime Pod 可并发执行的 Runs 数。
- `spec.template`：用于创建 Runtime Pods 的 Pod template。
- `spec.template.spec.serviceAccountName`：可选的用户自定义 workload ServiceAccount；
  controller 会在同一 namespace 内授予 runtimed 所需权限。

## 创建 Run

```yaml
apiVersion: kruntimes.io/v1alpha1
kind: Run
metadata:
  name: hello
spec:
  runtime: bash
  source:
    inline: |
      echo hello
```

scheduler 会 watch Pending Runs，并将它们分配到同一 namespace 内健康的 Runtime Pods。

## 用 krt 向 Session Run 发送输入

`krt session attach` 连接到已处于 `Ready` 状态的 Session Run，并逐行提交输入。
每行生成一个独立的请求。两种文本输入格式都会去掉行尾换行，保留其他空白字符，
空行也会提交。

| 输入格式 | 每行填入的字段 |
| --- | --- |
| `--input shell`（默认） | `command.shell` |
| `--input stdin` | `command.stdin` |

```bash
krt session attach my-session --input shell
krt session attach my-session --input stdin
```

只指定输入格式时，其他命令字段可以留空，由 runtime 决定如何处理请求。
如果 runtime 需要指定可执行程序，把命令和参数放在 `--` 后面，填入 `command.argv`。
例如，可以让 bash runtime 用 `cat` 读取每条请求的 stdin。

```bash
printf '%s\n' 'hello' |
  krt session attach shell-session --input stdin -- cat -n
```

使用 `--env KEY=VALUE`（可重复）、`--working-directory PATH` 或 `--timeout 5s`
可为每条请求设置相同字段。如果需要逐行指定不同字段，使用 `--input ndjson`，
每行提交一个完整的 JSON 操作。其中 `command.stdin` 使用 Base64 编码。
加上 `--output ndjson` 可按行输出 JSON 事件。

使用 `krt session attach <run> --history=all` 可以在读取输入前，按创建时间回放仍保留的
Operation。对于尚未结束的 Operation，回放只显示列出历史时已经记录的事件。NDJSON 会为每个
Operation 输出一条 `history_operation` 摘要，每条历史记录都带 `historical: true` 和
`operationID`。历史中的失败会显示出来，不影响本次 attach 的退出状态。

## 使用环境变量

```yaml
apiVersion: kruntimes.io/v1alpha1
kind: Run
metadata:
  name: env-example
spec:
  runtime: bash
  env:
    MESSAGE: hello
  source:
    inline: |
      echo "$MESSAGE"
```

不要把 secrets 直接放在 `Run.spec.env`。请使用 namespace 隔离、Runtime-controlled
mounts，或适合你的集群的 admission policy。

## 使用 Inline Source

Inline source 是独立脚本。当 `spec.source.inline` 存在时，runtimed 会把它写入默认
的 `script` 文件，并忽略 task `entrypoint` 和 `args`。

```yaml
apiVersion: kruntimes.io/v1alpha1
kind: Run
metadata:
  name: inline-example
spec:
  runtime: bash
  source:
    inline: |
      echo "hello from inline source"
```

## 使用 Entrypoint 和 Args

Entrypoint 会选择 prepared workspace 中要执行的相对文件路径，适用于 Git source 或
workspace 中已经存在的文件。Entrypoints 必须是相对路径，且不能包含 `..`。

```yaml
apiVersion: kruntimes.io/v1alpha1
kind: Run
metadata:
  name: script-example
spec:
  runtime: bash
  source:
    repoURL: https://github.com/example/scripts.git
    commitSHA: main
  mode:
    task:
      entrypoint: run.sh
```

使用 `entrypoint` 时，`args` 会作为参数传给该文件。对于内置 Bash Runtime：

```yaml
apiVersion: kruntimes.io/v1alpha1
kind: Run
metadata:
  name: script-args-example
spec:
  runtime: bash
  source:
    repoURL: https://github.com/example/scripts.git
    commitSHA: main
  mode:
    task:
      entrypoint: run.sh
      args:
        - hello
```

## 不使用 Source 时使用 Args

当没有准备 source 或 entrypoint 文件时，`mode.task.args` 由所选 Runtime 解释：

- 内置 Bash 会将一个 arg 作为 `bash -c <arg>` 执行。
- 内置 Bash 会保留显式 `sh -c ...` 和 `bash -c ...` invocation。
- 内置 Bash 保持旧的多 arg 行为：把 args 拼成以换行分隔的 Bash script lines。
- 内置 Python 会执行 `python <args...>`。

通过 CLI 使用 shell 行为时，请显式传 shell：

```bash
krt run --runtime bash -- sh -c 'echo "hello from $SHELL"'
```

CLI 会把 command words 存入 `spec.mode.task.args`。

对于可重复的脚本，优先使用 source mode：

```bash
krt run --runtime bash --file ./script.sh
```

## Outputs

workload 以 `KEY=VALUE` 行的形式将结构化 outputs 写入 `$KRUNTIME_OUTPUTS`。
runtimed 会把有界 outputs 存储到 `Run.status.outputs`。

```bash
echo "result=ok" >> "$KRUNTIME_OUTPUTS"
```

## Artifacts

`$KRUNTIME_ARTIFACTS_DIR` 下的文件会通过配置的 ArtifactStore 持久化。
Run status 存储紧凑的 `artifactRefs` metadata，而不是完整 artifact data。

```bash
mkdir -p "$KRUNTIME_ARTIFACTS_DIR"
echo "artifact body" > "$KRUNTIME_ARTIFACTS_DIR/result.txt"
```

## 取消

设置 `spec.cancelRequested` 请求取消：

```bash
kubectl patch run hello --type merge -p '{"spec":{"cancelRequested":true}}'
```

取消生效后，终态 phase 会变为 `Cancelled`。

## Timeout 和 Retry

Runs 可以定义 timeout 和 retry policy。Timeout 会以 `Timeout` 终态结束，而不是泛化为
`Failed`。

Retry 语义是 at-least-once。Runtime Servers 必须让重复 `Execute` delivery 具备确定性
且安全。

## Logs

完整 stdout 和 stderr 通过带 Run UID 的结构化 runtimed logs 暴露。它们不会被完整复制到
`status.message`。

## WorkflowRun Skeleton

`WorkflowRun` 是 reusable workflow model 的 execution-instance API。它会执行 inline jobs、
观察其 child Runs、将有界的 step/job outputs 投影到 status，并遵守 dependency ordering。job
也可以调用 namespace-local reusable Workflow。

创建一个 inline WorkflowRun manifest：

```yaml
apiVersion: kruntimes.io/v1alpha1
kind: WorkflowRun
metadata:
  name: ci-demo
spec:
  jobs:
    test:
      runs-on: bash
      steps:
        - name: unit
          run: make test
```

使用 `krt` 提交并查看：

```bash
krt wf run -f workflowrun.yaml -n default
krt wf run ls -n default
krt wf run get ci-demo -n default
krt wf run delete ci-demo -n default
```

直接创建 inline WorkflowRun：

```yaml
apiVersion: kruntimes.io/v1alpha1
kind: WorkflowRun
metadata:
  name: release-demo
spec:
  jobs:
    build:
      runs-on: bash
      steps:
        - name: package
          run: make package
```

`krt wf run -f` 也接受一个小型 GitHub Actions 风格 workflow file，并将其转换为 inline
`WorkflowRun`。

对于 reusable Workflow definitions：

```bash
krt wf create -f workflow.yaml -n default
krt wf ls -n default
krt wf trigger build-and-test --set ref=main -n default
krt wf delete build-and-test -n default
```

`krt wf trigger` 会读取 reusable Workflow、校验传入 inputs、将 `inputs.*` expressions
渲染到 inline jobs，并创建对应的 `WorkflowRun`。

`krt wf run cancel` 是为未来 cancellation API 预留的命令；当前会返回明确的 unsupported
error。

## CLI

`krt` CLI 支持 kubeconfig/context、namespace 选择、等待、输出格式、logs、取消和结果查看。
发布的 release binaries 见 [Release Process](release.md)。
