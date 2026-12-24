# 算电协同智能体（Aitra CPCA）

> 面向 Kubernetes 大模型推理的算电协同闭环系统：精准计量每 token 能耗（`J/token`），在时延 SLO 边界内按实测能效弹性调控 GPU 副本，并在同一请求轨迹下与主流方案公平对比。

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![CI](https://github.com/yanghao-ai/energy-compute-coordination-agent/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/yanghao-ai/energy-compute-coordination-agent/actions/workflows/ci.yml)

[English](README.md) | 简体中文

## 为什么做这件事

大语言模型推理（如 vLLM）在真实业务中存在明显的波峰波谷：按峰值静态配置 GPU 会在低谷期造成大量空载耗电，而传统基于队列或利用率的弹性扩缩容只看算力指标、不感知真实能耗，往往难以兼顾**能效**与**时延 SLO**。

**算电协同智能体（Compute-Power Coordination Agent，简称 CPCA）** 将**单位有效产出的能耗**（`J/token`）直接引入 Kubernetes 推理控制闭环：

- **可归属的能效计量**：把物理 GPU 能耗精准归属到对应 vLLM Pod 与输出 token，打通“电力消耗”与“有效算力产出”。
- **SLO 边界内的能效决策**：基于离线标定的 `(QPS, 副本数)` 能效画像与在线负载趋势，动态选择满足时延约束且 `J/token` 最低的 GPU 副本数。
- **同轨迹公平对照**：用同一套冻结提示词和泊松请求轨迹，对比 CPCA 与 KEDA、AIBrix、Zeus、vLLM 优先级等主流方案的能耗、时延与稳定性，所有结果可在对比看板中复现与审计。

CPCA 属于 Aitra 生态，内置扩展自 [Aitra Meter](https://github.com/aitra-ai/aitra-meter) 的计量组件（`cpca-meter`），保留 `aitra_` 指标命名，无需额外部署其他 Aitra 服务即可独立运行。

## 工作原理

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.zh-CN.svg">
  <img src="docs/images/overview-light.zh-CN.svg" width="100%" alt="各种策略下，同一批请求发给运行 vLLM 的 Deployment。cpca-meter 把 vLLM 的 token 数和 DCGM 的 GPU 能耗合在一起，energyops 读取它的快照并调整副本数。">
</picture>

系统围绕“**离线标定 → 在线闭环 → 同轨迹验收**”三个阶段运行：

1. **离线标定（一次标定，多次复用）**<br>
   冻结测试提示词，搜索各 GPU 副本数在时延 SLO 内可承载的最大吞吐，测出不同 `(QPS, 副本数)` 组合下的 `J/token`，封存为可复用的能效画像。
2. **在线算电协同闭环（计量 → 决策 → 安全执行）**
   - **计量与归属（`cpca-meter`）**：采集物理 GPU 能耗计数器（DCGM）与 vLLM 输出 token、排队深度，结合 `kubelet / CRI` 设备映射完成 `Pod ↔ GPU` 能耗归属，统一输出 `J/token` 快照。
   - **动态能效决策（`energyops`）**：仅依据实测通过的画像点做决策；负载上升时先按趋势外推并叠加安全裕量（默认 +1 QPS），在满足 SLO 的候选副本中优先选择 `J/token` 最低的配置；无可行副本时拒绝盲目动作。
   - **安全门禁与执行**：命令默认只做预检，需显式传入 `--execute` 才触发执行；每次运行严格限定目标 Deployment、允许副本范围与运行时长，并通过 Kubernetes Lease 保证互斥控制，扩缩容后核验 Pod 就绪与 GPU 释放。
3. **同轨迹对比与看板验收**<br>
   实验回放器在同一套请求轨迹下串行运行多种策略，校验实验可比性与四项闭环门禁（链路、SLO、能耗计量、环境清理），在对比看板中最多并排展示 4 组动态负载结果。

## 策略对照

本项目将每种调控策略编为一个实验组（以字母标识），覆盖**算力编排、功率调控与负载优先级**三类协同维度，均可在看板中直接对比：

| 组 | 策略 | 协同维度 | 副本数控制方 | 指南 |
| --- | --- | --- | --- | --- |
| **P** | **CPCA**：依据实测 `J/token` 能效画像、请求速率及其趋势动态扩缩 | 算力编排（本项目） | CPCA | [快速上手](docs/guides/getting-started.md)、[动态负载](docs/guides/dynamic-load.md) |
| **A** | **AIBrix 求解器**：按实测请求速率与请求长度求解最低 GPU 成本 | 算力编排（基线） | AIBrix 求解器 | [AIBrix](docs/guides/aibrix.md) |
| **K** | **KEDA（队列）**：依据 vLLM 排队等待请求数弹性扩缩 | 算力编排（基线） | KEDA | [KEDA](docs/guides/keda.md) |
| **W** | **KEDA（功率）**：依据 GPU 实时功耗弹性扩缩 | 算力编排（基线） | KEDA | [KEDA](docs/guides/keda.md) |
| **Z** | **Zeus**：按请求速率动态设定 GPU 功率上限 | 功率调控（基线） | 固定 | [GPU 功率与频率](docs/guides/gpu-power.md) |
| **R** | **vLLM 优先级**：实时请求（Live）优先于批量请求（Batch） | 负载优先级（基线） | 固定 | [请求优先级](docs/guides/priority.md) |

其中 **P** 为本项目的算电协同控制器，其余均为基于原版 KEDA、AIBrix、Zeus 与 vLLM 组件构建的对照组。

另有四个辅助组，用来帮助解释结果：**F**（什么都不调整，最基本的对照）、**G**（KEDA，依据 GPU 利用率）、**V**（KEDA，依据 KV 缓存使用率）、**P-f**（与 P 相同，并设置经过实测的 GPU 频率）。说明见[快速上手](docs/guides/getting-started.md)、[KEDA](docs/guides/keda.md) 与 [GPU 功率与频率](docs/guides/gpu-power.md)。

## 没有 GPU 也能先体验看板

可视化看板支持使用示例数据在本地运行（需要 Node.js 22.18 或更高版本）：

```bash
cd showcase-dashboard
npm ci
npm run sample                 # 生成 sample/dynamic.json
cp .env.example .env.local     # 将 ENERGYOPS_DYNAMIC_DATA_FILE 设为该文件的绝对路径
npm run dev                    # 访问 http://localhost:3504
```

> 示例数据为模拟数据，仅用于预览看板交互与图表样式。

## 在 GPU 节点上运行

### 环境要求

- Kubernetes 集群中一台配备 NVIDIA GPU 的 Linux 节点（需节点 root 权限）；
- 容器运行时为 Docker 或 containerd，并已安装 NVIDIA Device Plugin；
- Go 1.26 与 Python 3.10+（用于构建与运行工具）；
- 集群已安装 KEDA（仅 **K**、**W**、**G**、**V** 四组需要）。

### 运行步骤

1. 按 [部署文档](deploy/energyops/README.md) 部署 vLLM 模型与 GPU 监控指标。
2. 按 [快速上手](docs/guides/getting-started.md) 完成离线标定并运行策略对比：

```bash
project() { python3 scripts/energyops-project.py --project my-project/project.json "$@"; }

project doctor                # 检查依赖工具是否完备
project prepare               # 冻结测试提示词
project plan                  # 预检标定计划（不发送请求）
project calibrate --execute   # 实测各副本数容量与 J/token 能效
project analyze               # 基于原始记录重算统计结果
project profile               # 生成供控制器使用的能效画像

project run --group P --qps 5 --replicas 2 --allowed-replicas 1 2            # 仅预检
project run --group P --qps 5 --replicas 2 --allowed-replicas 1 2 --execute  # 实际执行
```

> 离线标定需对每种副本数下的每个负载点重复测量 3 次（每次 3 分钟），示例配置最长运行 5 小时；标定完成后可在相同环境下重复复用。

## 现状与限制

当前为早期开源版本（0.x），命令与配置文件格式仍可能演进：

- **定位为可复现实验系统**：控制器在单次实验生命周期内生效，尚未封装为常驻集群的自动化 Operator。
- **单节点整卡支持**：支持单节点上的 vLLM（每副本独占 1 张完整 NVIDIA GPU），暂不支持 MIG、共享 GPU 与多卡张量并行副本。
- **画像强绑定校验**：能效画像仅对标定时的模型、镜像、GPU 型号、负载特征与时延 SLO 有效，条件变化时控制器会拒绝复用。
- **能耗口径**：计量范围为物理 GPU 能耗，不含 CPU、内存与机房制冷能耗。
- **实验可重复性**：单次对比仅反映当次测量结果，形成统计结论前建议重复多次实验。

后续规划请参见 [ROADMAP.md](ROADMAP.md)。

## 文档导航

详细指南与参考文档目前为英文版：

| 文档 | 内容 |
| --- | --- |
| [部署清单](deploy/energyops/README.md) | 模型、GPU 指标与 Prometheus 部署清单 |
| [快速上手](docs/guides/getting-started.md) | 从已部署模型到首次策略对比 |
| [离线标定](docs/guides/calibration.md) | 容量搜索、能效矩阵与画像复用 |
| [动态负载](docs/guides/dynamic-load.md) | 波动负载、同轨迹回放与看板 |
| [KEDA](docs/guides/keda.md)、[AIBrix](docs/guides/aibrix.md)、[请求优先级](docs/guides/priority.md)、[GPU 功率与频率](docs/guides/gpu-power.md) | 各对照策略配置指南 |
| [配置参考](docs/reference/configuration.md) | 项目、基准测试与计量配置文件字段说明 |
| [命令参考](docs/reference/commands.md) | 各命令职责与变更范围 |
| [结果说明](docs/reference/results.md) | 输出文件、门禁判定与能耗计算口径 |
| [计量接口](docs/reference/meter.md) | HTTP 快照 API 与 Prometheus 指标 |
| [架构文档](ARCHITECTURE.md) | 组件拆解、单次运行流程与代码位置 |
| [变更记录](CHANGELOG.md) | 各版本更新说明 |

## 目录结构

```
cmd/                  energyops、cpca-meter 与 cpca-observe 入口
internal/energyops/   能效决策、运行协调与 Kubernetes 交互
internal/calibration/ 标定证据数据结构与校验逻辑
internal/meter/       扩展自 Aitra Meter 的计量与归属引擎
scripts/              命令行工具、负载生成器与实验回放器
deploy/energyops/     Kubernetes 部署清单
examples/energyops/   可直接复制的示例配置
showcase-dashboard/   可视化对比看板
docs/                 使用指南与参考文档
```

## 参与贡献

欢迎提交 Issue、提问或 PR，构建、测试与提交规范见 [CONTRIBUTING.md](CONTRIBUTING.md)；安全问题请按 [SECURITY.md](SECURITY.md) 报告。

## 许可证

[Apache License 2.0](LICENSE)。第三方组件声明见 [NOTICE](NOTICE)。
