---
title: "配置"
---

本页总结最常见的配置面。

## Helm Values

platform chart 配置：

- scheduler 和 controller replicas，
- image repositories、tags 和 pull policy，
- imagePullSecrets，
- leader election，
- service accounts 和 RBAC，
- security contexts，
- metrics Services，
- 可选 ServiceMonitor，
- node selectors、tolerations 和 affinity。

应用前可以先渲染 chart 输出：

```bash
helm template kruntimes ./charts/kruntimes --namespace kruntimes-system
```

仅贡献者使用的 Make variables 和 chart validation commands 见
[Development Guide](development.md) 和 [Testing Guide](testing.md)。

## Session Journal 保留

Session operation event 会持久化到每个 operation 的 journal，reader 可以 attach 并在 cursor 之后重放
retained event。terminal journal 可以在 Run 被删除前清理：

| 配置 | 默认值 | 含义 |
| --- | --- | --- |
| `runtimed.session.journalTerminalTTL` | `0s` | terminal event 之后经过该时长就删除 journal。`0s` 表示不做 TTL 清理。 |
| `runtimed.session.journalMaxTerminalPerRun` | `0` | 每个 Session Run 最多保留多少个 terminal journal，超出的从最旧开始删除。`0` 表示不按数量清理。 |
| `runtimed.session.journalGCInterval` | `1m` | runtimed 清理 terminal journal 的间隔。配置了任一 limit 时，`0` 会回退为 `1m`。 |

两个 limit 可以同时设置。non-terminal journal 和 active operation 永远不会被清理。journal 被清理后，
attach 到该 operation 会返回 `NotFound`；durable replay 只在 retention 窗口内有效。

## Console TLS

Console 随 `kruntimes` chart 一同安装，并且只暴露 HTTPS。对于本地开发或明确受信任的部署，
chart 默认会生成 certificate：

```yaml
console:
  tls:
    selfSigned: true
```

要挂载已有 TLS Secret，需要显式选择该来源：

```yaml
console:
  tls:
    selfSigned: false
    secretName: console-tls
```

要由 cert-manager 签发 certificate，关闭 chart 生成并引用已有 Issuer 或 ClusterIssuer。该
issuer 本身可以是 cert-manager 的 self-signed issuer。

```yaml
console:
  tls:
    selfSigned: false
    secretName: console-tls
    certManager:
      enabled: true
      issuerRef:
        name: platform-ca
        kind: ClusterIssuer
```

`selfSigned`、已有 Secret 和 `certManager.enabled` 是互斥选择。Service 始终为 `ClusterIP`；
ingress 或其它对外暴露需要单独配置。

## Run Extension API

`runExtensionAPI.enabled` 独立于始终安装的 Kruntimes Console，默认是 `true`。它安装
`logs.kruntimes.io/v1alpha1`、`sessions.kruntimes.io/v1alpha1` 和
`functions.kruntimes.io/v1alpha1` 三个 APIService 及独立
backend。这是 `krt logs` 和 Console 的默认
transport：普通 kubeconfig authentication（包括 client certificate）由 Kubernetes API server 验证。
caller 只需要 `logs.kruntimes.io` `runs/log` subresource 的 `get`；不需要 `kruntimes.io/runs get` 或
`pods/log`。

这两个 APIService 是 cluster-scoped，因此同一集群中每个 API group/version 只能有一个
Run extension API backend。若在同一集群安装第二个 kruntimes platform release，应保留拥有该 API
的 release 的 `runExtensionAPI.enabled: true`，并将其它 release 设为 `false`。

```yaml
runExtensionAPI:
  enabled: true
```

旧的 `logAPI` values key 仍可覆盖已有 Helm values 文件中的对应设置，但不包括
`image`：旧镜像只包含日志 API binary。新配置应使用
`runExtensionAPI` 和 `run-extension-apiserver` 镜像。

Run logs、浏览器 Session operation、Session 文件读取和 Function invocation 使用该聚合 API。
Console 仅把浏览器 Session operation 转发给它，自身不再持有 Runtime data plane。

`krt session exec` 和 `krt session attach` 也通过 Kubernetes API server 使用 Session
subresource。caller 需要指定 `kruntimes.io/runs` 和 `sessions.kruntimes.io/runs/session`
的 `get` 权限。Function caller 需要对指定 Run 的 `functions.kruntimes.io` `runs/function`
有 `create` 权限。

### 公开资源列表

namespace、Run、Runtime 和 WorkflowRun **列表**默认无需 token 即可查看。该行为由
`console.publicRead.enabled` 控制；设置为 `false` 后，所有 API 请求都需要 bearer token：

```yaml
console:
  publicRead:
    enabled: false
```

chart 只给 Console ServiceAccount 授予 `namespaces`、`runs`、`runtimes` 和 `workflowruns` 的
`get`/`list` 权限。它们的详情仍必须使用 caller 的 bearer token。日志请求需要
`logs.kruntimes.io` `runs/log` subresource 的 `get`。

## Runtime Capacity

Runtime capacity 在 Runtime CRD 中声明：

```yaml
spec:
  capacity:
    resources:
      runs: 4
      gpu: 1
```

controller 会把声明的静态 capacity 复制到 Runtime Pod annotations。scheduler 会从 Run
state 跟踪快速变化的 active usage。

## Runtime Pod Template

Runtime Pod 自定义配置位于 `Runtime.spec.template`。

```yaml
spec:
  template:
    spec:
      serviceAccountName: custom-runtime-sa
      nodeSelector:
        workload: kruntimes
      tolerations:
        - key: dedicated
          operator: Equal
          value: runtimes
          effect: NoSchedule
```

controller 保留 kruntimes 需要的字段。不要覆盖注入的 `runtimed` container，也不要覆盖
kruntimes 管理的 labels 和 annotations。

## Artifact Stores

workloads 将 artifacts 写到 `$KRUNTIME_ARTIFACTS_DIR` 下，并通过 Runtime artifact store
持久化。

支持的 backends：

- filesystem/PVC，
- S3-compatible object storage。

Run status 在 `status.artifactRefs` 中存储有界 metadata，而不是完整 artifact contents。

## 暴露给 Runs 的环境变量

| Variable | Purpose |
| --- | --- |
| `KRUNTIME_OUTPUTS` | workloads 写入有界 `KEY=VALUE` outputs 的文件。 |
| `KRUNTIME_ARTIFACTS_DIR` | workloads 写入需要持久化的文件和目录的位置。 |

## Benchmark Variables

| Variable | Default | Description |
| --- | --- | --- |
| `KRUNTIMES_BENCHMARK_RUNS` | `50` | benchmark harness 创建的 Runs 数量。 |
| `KRUNTIMES_BENCHMARK_CONCURRENCY` | `10` | 并发 Kubernetes create requests 数量。 |
| `KRUNTIMES_BENCHMARK_REPLICAS` | `2` | Runtime replica count。 |
| `KRUNTIMES_BENCHMARK_CAPACITY` | `4` | 每个 Runtime Pod 的 Runs capacity。 |
| `KRUNTIMES_BENCHMARK_SLEEP` | `500ms` | workload sleep 时长。 |

见 [Performance Benchmarks](benchmarks.md)。
