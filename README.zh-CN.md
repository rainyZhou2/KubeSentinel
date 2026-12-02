<div align="center">

# SRE Operator

**Reliability by design. Autonomy by extension.**

![Go](https://img.shields.io/badge/language-Go-00ADD8)
![Kubernetes](https://img.shields.io/badge/platform-Kubernetes-326CE5)
![Agent ready](https://img.shields.io/badge/architecture-Agent--Ready-7957D5)
![License target](https://img.shields.io/badge/license_target-Apache--2.0-blue)

[English](README.md) · [简体中文](README.zh-CN.md)

</div>
## 项目介绍

SRE Operator 是一个面向通用 Kubernetes 基础设施的可靠性控制平面。无需 Agent 或 LLM 即可运行基础故障发现、风险预防、确定性 RCA、策略驱动自愈和恢复验证；通过标准化能力、事件和操作协议，让 Agent 低成本接入。SreAgentHarness 是重点集成，而非核心依赖。

> 默认以 ObserveOnly 运行 Deployment 检测和 Incident 调查。显式启用 Helm 的 `scaleWorker.enabled` 和 `runbookActions.enabled` 后，RuleDriven Runbook 可提交独立审批的 Deployment 扩容或回滚，并分别验证资源和业务恢复。下表列出 Reliability OS 的建设目标。

## 总体架构

Reliability OS 以 Kubernetes Operator 持有治理状态，由确定性规则提供基础能力。Agent 通过开放接口扩展，Console 通过公开 API 提供统一产品入口。

## 核心能力

|能力|目标|
|---|---|
|感知|自动发现、Watch、动态拓扑、变更追踪|
|检测与预防|资源异常、SLO、容量风险、单点风险|
|RCA|证据关联、候选根因、反证与未知状态|
|自愈|确定性 Runbook、审批、操作、效果验证|
|事件|标准化、可靠投递、关联 Incident 与外部 Work|
|Agent 接入|REST、MCP、SDK、能力发现|
|生产安全|权限、预算、幂等、冲突协调、恢复|

## Event–Work 与 Agent

本地自动化与外部 Work 共用一个安全操作入口。Agent 可以查询故障、拓扑、证据与风险，提出方案并提交受授权的操作；不需要理解内部控制器实现。[SreAgentHarness](https://github.com/rainyZhou2/SreAgentHarness) 负责其自身的持续 Work 和高级推理。

## 安全处置

默认 ObserveOnly；显式启用 RuleDriven、AgentAssisted 或 AgentOrchestrated。操作成功与业务恢复独立验证，未知效果必须先检查，不能盲目重试。

## 指标检测

通过 Helm 的 `reportPrometheusURL` 和 `reportMetricRules` 配置按 UID 采样的多窗口错误预算和 PVC 耗尽预测。巡检报告保留评估结果与证据时间，告警沿用可靠事件投递。

## 开发与贡献

从源码构建 Operator，并通过 [Helm Chart](charts/kubeoperator) 部署到独立的 Operator 命名空间。使用 `go test ./...` 验证 Go 包。
