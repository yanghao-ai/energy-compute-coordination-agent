# 算电协同智能体

> 面向 Kubernetes 上大模型推理的能源感知扩缩容：测出能耗，按实测结果选择副本数，再用同样的请求与其他策略对比验证。

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![CI](../../actions/workflows/ci.yml/badge.svg?branch=main&event=push)](../../actions/workflows/ci.yml)

[English](README.md) | 简体中文

算电协同智能体（Energy-Compute Coordination Agent，简称 CPCA）测量 vLLM 服务在不同负载、不同副本数下**每输出一个 token 消耗多少焦耳**，然后在你设定的时延要求内，为当前负载选出合适的副本数。

它还回答下一个问题：和现有方案相比，这样做到底省不省电？实验程序让同一个模型在其他策略下处理同一批请求，例如 KEDA、GPU 功率上限或固定副本数，并用同样的方法记录每种策略的能耗、时延和错误。

CPCA 属于 Aitra 生态。计量组件已内置在本项目中，由 [Aitra Meter](https://github.com/aitra-ai/aitra-meter) 扩展而来，不需要另外部署 Aitra 的服务，并保留了 `aitra_` 开头的指标名。

## 工作原理

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/overview-dark.zh-CN.svg">
  <img src="docs/images/overview-light.zh-CN.svg" width="100%" alt="各种策略下，同一批请求发给运行 vLLM 的 Deployment。cpca-meter 把 vLLM 的 token 数和 DCGM 的 GPU 能耗合在一起，energyops 读取它的快照并调整副本数。">
</picture>

1. **计量。** `cpca-meter` 读取每张 GPU 的能耗计数器，以及每个 vLLM Pod 的 token 和排队指标，并根据 kubelet 和容器运行时的记录判断哪张 GPU 属于哪个 Pod。这些数据合成一份快照，可以存入 SQLite。
2. **标定。** 基准测试先固定你提供的提示词，再找出每种副本数在时延要求内每秒最多能处理多少请求，并测出每种负载和副本数下每 token 的能耗。结果保存为能效画像，可以重复使用。
3. **决策。** 控制器只使用实测并且通过的数据点。当前负载正好测过，就选每 token 能耗最低的副本数；没有测过，就选已确认能力足够的最小副本数。负载变化时，会先按上升趋势外推请求速率，再加上保护裕量，默认每秒 1 个请求。没有任何副本数能承担这个负载时，它拒绝动作。
4. **安全执行。** 大多数命令默认只检查输入，由你加上 `--execute` 明确批准后才真正执行，例外情况见[命令参考](docs/reference/commands.md)。每次运行只限于一个 Deployment、你允许的副本数和固定的时长，并用 Kubernetes Lease 保证同一时间只有一次运行能控制这个 Deployment。
5. **对比。** 实验程序用另一种策略重放同样的请求，先确认两次运行可以比较，再给出差异。看板最多可以并排查看四次动态负载的运行。

## 策略

代码把每种策略称为一个组，用字母表示。主要的实验组有六个：

| 组 | 策略 | 副本数由谁决定 | 指南 |
| --- | --- | --- | --- |
| **P** | CPCA 算电协同决策：依据实测能耗与能力、请求速率及其趋势 | CPCA | [快速上手](docs/guides/getting-started.md)、[动态负载](docs/guides/dynamic-load.md) |
| **K** | KEDA，依据 vLLM 队列中等待的请求数 | KEDA | [KEDA](docs/guides/keda.md) |
| **W** | KEDA，依据 GPU 功率 | KEDA | [KEDA](docs/guides/keda.md) |
| **A** | AIBrix 求解器，按实际请求速率和请求长度求最低 GPU 成本 | AIBrix 求解器 | [AIBrix](docs/guides/aibrix.md) |
| **R** | vLLM 原生优先级，实时请求（Live）优先于批量请求（Batch） | 固定 | [请求优先级](docs/guides/priority.md) |
| **Z** | Zeus，按请求速率选择 GPU 功率上限 | 固定 | [GPU 功率与频率](docs/guides/gpu-power.md) |

另有四个组，用来帮助解释结果：

| 组 | 策略 | 副本数由谁决定 | 指南 |
| --- | --- | --- | --- |
| **F** | 什么都不调整，最基本的对照 | 固定 | [快速上手](docs/guides/getting-started.md) |
| **G** | KEDA，依据 GPU 利用率 | KEDA | [KEDA](docs/guides/keda.md) |
| **V** | KEDA，依据 KV 缓存使用率 | KEDA | [KEDA](docs/guides/keda.md) |
| **P-f** | 与 P 相同，并设置经过实测的 GPU 频率 | CPCA | [GPU 功率与频率](docs/guides/gpu-power.md) |

P 和 P-f 是本项目自己的控制器，其余都是对照组，使用原版的 KEDA、AIBrix、Zeus 和 vLLM 组件。

## 没有 GPU 也能先看看

看板可以用示例数据运行，需要 Node.js 22.18 或更高版本：

```bash
cd showcase-dashboard
npm ci
npm run sample                 # 生成 sample/dynamic.json
cp .env.example .env.local     # 把 ENERGYOPS_DYNAMIC_DATA_FILE 设为该文件的绝对路径
npm run dev                    # http://localhost:3504
```

示例数据是编造的，只用来展示图表的样子。

## 在 GPU 节点上运行

需要准备：

- Kubernetes 集群中一台带 NVIDIA GPU 的 Linux 节点，并且有该节点的 root 权限；
- 容器运行时为 Docker 或 containerd，并已安装 NVIDIA device plugin；
- Go 1.26 和 Python 3.10 或更高版本，用来构建和运行工具；
- 集群中已安装 KEDA，仅 K、G、V、W 四组需要。

步骤：

1. [部署模型和 GPU 指标](deploy/energyops/README.md)。
2. 按[快速上手](docs/guides/getting-started.md)标定模型，运行 P、固定副本和 KEDA 三组，然后对比结果。

整个实验用同一个命令完成：

```bash
project() { python3 scripts/energyops-project.py --project my-project/project.json "$@"; }

project doctor                # 检查工具是否装齐
project prepare               # 固定提示词
project plan                  # 检查基准测试的设置，不发送请求
project calibrate --execute   # 测量能力和能耗
project analyze               # 从原始文件重新计算结果
project profile               # 生成控制器使用的能效画像

project run --group P --qps 5 --replicas 2 --allowed-replicas 1 2            # 只检查
project run --group P --qps 5 --replicas 2 --allowed-replicas 1 2 --execute  # 真正运行
```

这些命令需要的配置文件，以及标定后、首次运行前的一个步骤，见快速上手。

标定比较费时：每种副本数下的每个负载要测三次，每次三分钟。示例配置最多运行五小时。

## 现状与限制

目前是早期版本（0.x），命令和文件格式仍可能变化。

- **本仓库还没有收录真实 GPU 上的结果。** 这个版本通过了自动化测试，并在模拟的 GPU 节点上运行过。因此文档不给出任何省电数字，请在自己的硬件上测量。
- **这是一套实验系统。** 控制器只在你启动的一次运行期间工作，不是长期自动扩缩容的 Operator。
- 支持单节点上的 vLLM，每个副本独占一张完整的 NVIDIA GPU。不支持 MIG、共享 GPU 和多卡副本。
- 标定结果只对测量时的模型、镜像、GPU 型号、负载类型和时延要求有效。条件不符时，控制器拒绝使用。
- 能耗指 GPU 能耗，不含 CPU、内存和散热。
- 一次对比只是一组连续的运行，说明的是当次测到的情况，不构成统计结论。下结论前请重复多次。

[路线图](ROADMAP.md)列出了后续版本的一些想法。

## 文档

详细文档目前只有英文版。

| 文档 | 内容 |
| --- | --- |
| [部署](deploy/energyops/README.md) | 模型、GPU 指标和 Prometheus 的部署清单 |
| [快速上手](docs/guides/getting-started.md) | 从部署好的模型到第一次对比 |
| [标定](docs/guides/calibration.md) | 能力搜索、能耗矩阵、复用标定结果 |
| [动态负载](docs/guides/dynamic-load.md) | 变化的请求速率、重放、看板 |
| [KEDA](docs/guides/keda.md)、[AIBrix](docs/guides/aibrix.md)、[请求优先级](docs/guides/priority.md)、[GPU 功率与频率](docs/guides/gpu-power.md) | 其他各组 |
| [配置](docs/reference/configuration.md) | 项目、基准测试和计量配置文件的全部字段 |
| [命令](docs/reference/commands.md) | 每个命令做什么、会改动什么 |
| [结果](docs/reference/results.md) | 输出文件、合格条件、能耗的计算方法 |
| [计量](docs/reference/meter.md) | HTTP 接口和 Prometheus 指标 |
| [架构](ARCHITECTURE.md) | 组成部分、一次运行的步骤、各组对应的代码位置 |
| [变更记录](CHANGELOG.md) | 各版本的变化 |

## 目录结构

```
cmd/                  energyops、cpca-meter 和 cpca-observe
internal/energyops/   决策、运行协调、访问 Kubernetes
internal/calibration/ 标定证据的类型与校验
internal/meter/       计量组件，由 Aitra Meter 扩展而来
scripts/              命令行工具、负载生成器、实验程序
deploy/energyops/     Kubernetes 部署清单
examples/energyops/   可直接复制的配置文件
showcase-dashboard/   查看运行结果的网页看板
docs/                 指南与参考
```

## 参与贡献

欢迎反馈问题、提问和提交 PR。构建、测试和签署提交的方法见 [CONTRIBUTING.md](CONTRIBUTING.md)。安全问题请按 [SECURITY.md](SECURITY.md) 中的方式报告。

## 许可证

[Apache License 2.0](LICENSE)。来自其他项目的部分列在 [NOTICE](NOTICE) 中。
