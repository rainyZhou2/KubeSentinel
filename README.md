<div align="center">

# SRE Operator

**Reliability by design. Autonomy by extension.**

![Go](https://img.shields.io/badge/language-Go-00ADD8)
![Kubernetes](https://img.shields.io/badge/platform-Kubernetes-326CE5)
![Agent ready](https://img.shields.io/badge/architecture-Agent--Ready-7957D5)
![License target](https://img.shields.io/badge/license_target-Apache--2.0-blue)

[English](README.md) · [简体中文](README.zh-CN.md)

</div>
## Overview

SRE Operator is a general-purpose Kubernetes reliability control plane designed to detect faults, prevent incidents, perform evidence-driven deterministic RCA, execute policy-driven remediation, and verify recovery without requiring an agent or LLM. Open capabilities and event contracts make agent integration straightforward. [SreAgentHarness](https://github.com/rainyZhou2/SreAgentHarness) is a first-class optional integration.

> ObserveOnly runs Deployment detection and Incident investigation by default. Enable `scaleWorker.enabled` and `runbookActions.enabled` in Helm to let RuleDriven runbooks submit independently approved Deployment actions and track resource and business verification. The capability table describes the Reliability OS roadmap.

## Architecture

The Kubernetes Operator owns governance state and runs deterministic rules. Agents extend it through open interfaces, and the Console presents system state through the public API.

## Core capabilities

| Capability | Design goal |
|---|---|
| Discovery | Resource inventory, watches, topology and changes |
| Detection & prevention | Resource faults, SLOs, capacity and topology risks |
| RCA | Ranked hypotheses, evidence, counterevidence and uncertainty |
| Self-healing | Deterministic runbooks and recovery verification |
| Events | Durable delivery, incident correlation and Work binding |
| Agent readiness | REST, MCP, SDK and capability discovery |
| Safety | Authorization, idempotency, coordination and recovery |

## Event-driven Work

Local runbooks and external agents use the same guarded Action Service. Agents can inspect evidence, propose plans and submit authorized operations without depending on controller internals. External runtimes own their own durable Work and reasoning state.

## Safe operations

ObserveOnly is the default. RuleDriven, AgentAssisted and AgentOrchestrated require explicit configuration. Resource effects and business outcomes are verified separately; unknown effects require inspection rather than blind retries.

## Development and contributing

Build the Operator from source and deploy the [Helm chart](charts/kubeoperator) in a dedicated namespace. Run `go test ./...` to verify the Go packages.
