# Stage 3 教学实训伴侣（`teach-reposteward`）

> 在线分屏源码工作台与 6 章逐行剖析：[https://cs.playoffer.cn/projects/reposteward](https://cs.playoffer.cn/projects/reposteward)

本目录提供与墨圆大模型 Stage 3 旗舰项目配套的 **扩展脚手架 (`starter/`)**、**契约参考实现 (`reference/`)** 与 **Schema 2.0 自动化验收测试 (`tests/`)**，直接锚定仓库根目录中的真实 `RepoSteward` 生产控制面源码。

## 快速运行教学契约验收

```bash
# 运行全部 10 项 RepoSteward 架构契约测试并生成验收报告
python3 teach/reference/verify_extension.py

# 或直接运行 pytest
python3 -m pytest teach/tests/test_reposteward_contracts.py -v
```

---

# RepoSteward · 生产级 Coding Agent 控制面架构全景

## 1. 业务目标：超越“单次对话写代码”，构建可接续、可验证的工程控制面

大多数 Coding Agent Demo 停留在“给大模型一个终端工具，让它在单次聊天里改几行代码”。但在真实企业研发场景里，一个 Issue 从理解仓库、制定方案、跨多轮会话持续开发、在隔离环境中跑测试，到发起 PR 审阅与合入，往往跨越数小时甚至数天。只靠聊天记录（Chat History）推进研发会立刻撞上五大死穴：

1. **会话中断即失忆**：上下文窗口撑爆或换了一个会话后，模型忘了之前做过的架构决定、未完成事项与阻塞原因。
2. **上下文噪音淹没核心约束**：盲目把几十个文件全塞进 Prompt，既烧光 Token 预算，又把仓库必读规范挤出窗口。
3. **轻信 Agent 自述（Self-Report Bias）**：模型自信地说“我已经修复并通过了所有测试”，实际上它根本没跑测试，或者跑完测试后又偷偷改了一行代码。
4. **工具边界失控**：把全盘读写、执行任意 Shell 命令和直接合入 PR 的权限混在同一个 MCP 入口里，缺乏工作区作用域隔离与乐观锁保护。
5. **事实、派生视图与缓存混为一谈**：把 GitHub 拉取的临时观察结果和代码导览缓存当成权威任务真相，断网或刷新后状态错乱。

**RepoSteward** 是真实开源的 Coding Agent 本地项目控制面（MIT 协议，本专题固定锚定源码基线 `a5b80fb1d05802f227761d9b2ba78fb875159911`）。作为 Stage 3（高阶工程与生产治理）的旗舰架构项目，你将沿着十个真实源码章节，亲手拆解并验证这一生产控制面的每一道核心边界。

## 2. 系统总体架构与四类数据边界

RepoSteward 通过 CLI、MCP、插件与本地 Web 工作台四类入口对外服务，但所有入口在底层共享同一套应用服务与 SQLite 持久化控制面：

```mermaid
flowchart TB
    subgraph Surfaces[多入口接入层]
        CLI[CLI: cli.py / capabilities.py]
        MCP[MCP Server: integrations/mcp.py 7类受控工具]
        WEB[本地工作台: web/workbench.py + React UI]
    end

    subgraph ControlPlane[核心控制面服务]
        UND[代码理解: projects/understanding.py]
        TSK[任务与接续: tasks/external.py]
        CTX[上下文包与预算: context/pack.py + budget.py]
        VER[独立验证: verification/external.py]
        PIP[Issue-to-PR 交付管线: workflows/pipeline.py]
    end

    subgraph Storage[持久化与隔离边界]
        DB[(SQLite 台账: storage/store.py Schema v29)]
        ISO[隔离执行与受信任 Profile 沙箱]
    end

    CLI --> UND & TSK & CTX & VER & PIP
    MCP --> UND & TSK & CTX & VER
    WEB --> UND & TSK & VER
    TSK & CTX & VER & PIP --> DB
    VER --> ISO
```

阅读全部十个章节时，请始终沿着 **四类数据归属边界** 对照源码：

1. **权威项目与任务事实**：工作区绑定、任务契约、需求、决策、乐观锁版本号（`revision`）与允许动作，由 `Store` 在 SQLite 事务中维护。
2. **带版本与预算的上下文产物**：`ContextPack`、Checkpoint 与交接包，附带 `provenance` 摘要与截断说明；**保存 Checkpoint 成功绝不等于验证通过，更不授予发布权限**。
3. **独立验证证据**：强绑定 `source_snapshot_digest`、受信任 `VerificationProfile` 摘要与隔离执行结果。**源码只要改动一个字节，旧验证证据立刻失效（Stale）**。
4. **可重建缓存与投影视图**：代码理解导览索引、GitHub 观察快照与 Workbench HTTP 投影，永远保留采集时间戳与来源标识，绝不替代权威台账。

## 3. 与 Stage 3 课程模块的对应关系

- **M9 上下文工程与记忆架构** → Chapter 2–4（代码理解新鲜度、跨会话任务 Checkpoint、Context Pack 预算与必填溢出保护）。
- **M10 MCP 协议与多入口契约** → Chapter 1 & Chapter 7（CLI `capabilities` 自检、MCP `ScopedBridge` 七类工具 Schema 与工作区作用域绑定）。
- **M11 隔离执行、安全与可观测性** → Chapter 5–6 & Chapter 8（SQLite v29 事务与租约锁、独立验证证据新鲜度、本地工作台异步持久操作反馈）。
- **M12 端到端交付流水线与工程治理** → Chapter 9–10（Issue 到 PR 的准备/审阅/发布/合入四态治理、最小可复现扩展与诚实简历证据整理）。

## 4. 契约验证套件与 `verify_extension.py` 使用指南

本专题在 `reference/verify_extension.py` 与 `tests/test_reposteward_contracts.py` 中提供了一套零外部依赖（无需 API Key 与 Docker 即可本地秒级运行）的架构契约验证套件，涵盖源码基线完整性、Context Pack 预算裁剪与必填溢出保护、Checkpoint 乐观锁与幂等冲突、独立验证证据新鲜度失效判定、MCP 七类工具契约以及交付四态边界核对：

```bash
# 1. 运行 RepoSteward 核心架构契约单元测试（共 10 项测试）
python3 -m pytest content/projects/reposteward/tests/test_reposteward_contracts.py -v

# 2. 运行扩展验收脚本，产出平台标准 verification-report.json
python3 content/projects/reposteward/reference/verify_extension.py
```

执行后生成的 `verification-report.json` 与前两个项目遵循完全相同的平台 `auto_check_report` 契约，配合你的源码导览笔记与边界改进实验记录即可完成 Stage 3 结课提交。
