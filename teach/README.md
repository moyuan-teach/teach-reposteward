# Stage 3 教学实训伴侣（`teach-reposteward`）

> 在线分屏源码工作台与 6 章逐行剖析：[https://cs.playoffer.cn/projects/reposteward](https://cs.playoffer.cn/projects/reposteward)

本目录提供与墨圆大模型 Stage 3 旗舰项目配套的 **扩展脚手架 (`starter/`)**、**契约参考实现 (`reference/`)** 与 **Schema 2.0 自动化验收测试 (`tests/`)**，直接锚定仓库根目录中的真实 `RepoSteward` 生产控制面源码。

## 快速运行教学契约验收与一键生产控制面

```bash
# 1. 运行教学契约参考验证与架构单元测试
python3 teach/reference/verify_extension.py
python3 -m pytest teach/tests/test_reposteward_contracts.py -v

# 2. 启动重构版 RepoSteward 生产控制面 Web UI（Issue 整理 → 自动迭代 → 真实 Git/GitHub PR）
pip install -r control_plane/requirements.txt
./control_plane/start.sh
# 浏览器打开 http://127.0.0.1:8787

# 3. 运行控制面端到端测试（7/7）
python3 -m unittest discover -s control_plane/tests -v
```

---

# RepoSteward · 生产级 Coding Agent 控制面架构全景

## 1. 业务目标：超越“单次聊天写代码”，构建可接续、可验证的工程控制面

在 Stage 1（Evidence RAG）和 Stage 2（Controlled Agent）中，你已搭建过知识检索证据链与可控工具状态机。进入 Stage 3，我们要直面企业研发里最复杂的 Agent 形态——**Coding Agent**。

多数 Demo 仍停留在“给大模型挂一个终端工具，在单次聊天里改几行代码”。但在真实团队研发中，一个 Issue 从理解源码、跨多轮会话迭代、隔离验证到发起 PR 审阅与合入，往往跨越数小时甚至数天。仅靠 Prompt-Only 对话循环会立刻撞上五道工程断层：

1. **会话中断即失忆**：上下文触顶或切换模型客户端（如从 Claude Code 切到 Codex）后，已排除的死胡同决策与未完成测试全部蒸发。
2. **上下文失控与策略静默截断**：盲目塞入全仓文档并在超长时暴力截断，悄悄切掉 `AGENTS.md` 安全红线或任务契约。
3. **轻信 Agent 自述（Self-Report Bias）**：模型宣称“全部测试已通过”，实际可能只跑了单个用例、验证后又偷改代码，甚至删掉了失败断言。
4. **并发覆写与工具越权**：终端 Agent、后台 Worker 与 Web 控制台同时操作同一任务，缺少事务锁与单工作区绑定会导致状态损坏或跨仓路径穿越。
5. **把“代码改完”等同于“可合入主干”**：将本地准备、自动化验证、对外发布 PR 与人工复核混为一谈，缺乏明确阻断清单与审计链。

**RepoSteward** 是真实开源的 Coding Agent 本地项目控制面（MIT 协议）。本专题固定锚定其基线提交 **`a5b80fb1d05802f227761d9b2ba78fb875159911`**，采用「6 章真实源码精读 + `starter/extension_lab.py` 动手实现 + Schema 2.0 自动验收」双轨模式，带你吃透生产级控制面的每一道核心边界。

## 2. 八大核心模块：RepoSteward 控制面架构全景

RepoSteward 定位为**与已有 Coding Agent 协作的本地项目控制面**——编码交给你习惯的 Codex / Claude Code，而控制面在会话外牢牢守住项目事实、台账、预算、隔离验证与 PR 门禁：

```mermaid
flowchart TD
    M1["1. CLI 与离线能力自检 (cli.py + capabilities.py)"]
    M2["2. AST 静态理解与新鲜度索引 (projects/understanding.py)"]
    M3["3. 跨会话任务台账与双因子 Checkpoint (tasks/external.py)"]
    M4["4. Context Pack 信任分级与预算裁剪 (context/pack.py + budget.py)"]
    M5[("5. SQLite v29 台账与租约锁 (storage/store.py + RunLease)")]
    M6["6. 受信任隔离验证与 Stale-on-Diff (verification/external.py)"]
    M7["7. MCP 七工具单工作区 ScopedBridge (integrations/mcp.py)"]
    M8["8. 只读 Workbench 与 PR 四态门禁 (web/workbench.py + pipeline.py)"]

    M1 -->|"scan / guide / evidence"| M2
    M1 -->|"task start / checkpoint"| M3
    M1 -->|"mcp serve (单一 workspace)"| M7
    M1 -->|"web / prepare / submit / merge"| M8
    M2 -->|"带行号与 SHA-256 证据"| M4
    M3 -->|"契约与最新交接"| M4
    M3 -->|"乐观锁 + 幂等原子落账"| M5
    M4 -->|"有界包 + retrieval_clues"| M3
    M3 -->|"绑定 revision + snapshot"| M6
    M6 -->|"独立验证回执入库"| M5
    M7 -->|"只读 (project/understanding/context/evidence)"| M2
    M7 -->|"受控写 (checkpoint/operation)"| M3
    M7 -->|"按 Profile 请求验证 (verification)"| M6
    M5 -->|"read_only=True 投影"| M8
    M6 -->|"fresh + passed 解锁发布"| M8
    M8 -->|"Prepared -> Verified -> Published -> Merged"| M5
```

精读全部 6 章时，请始终沿着 **四类数据归属边界** 对照源码：
- **权威项目与任务事实**：工作区绑定、任务契约、`revision`、策略摘要与合并决策，由 `Store` 在 SQLite `BEGIN IMMEDIATE` 事务内维护；
- **带版本与信任标记的上下文产物**：`ContextPack` 与 `Checkpoint`，附四级信任标注与 `coverage` 截断记录，**保存 Checkpoint 绝不等于验证通过或授予发布权**；
- **独立验证证据**：强绑定 `source_snapshot_digest` 与受信任 `VerificationProfile` 摘要，**源码改动一字节即刻失效（Stale）**；
- **可重建缓存与只读投影**：AST 理解缓存、GitHub 观察快照与 Workbench 视图，带新鲜度标记，删掉可重建，绝不替代权威台账。

## 3. 为什么这样设计：6 组生产级架构取舍

| 架构决策维度 | RepoSteward 生产级设计 | 常见简化/Demo 做法 | 工程收益与代价取舍 |
| --- | --- | --- | --- |
| **状态归属** | **独立外部控制面**：任务事实与决策持久化在 SQLite，与模型会话彻底解耦 | **Prompt-Only Loop**：状态留在聊天历史或松散 JSON 中 | 根治跨会话失忆与换模型断链；代价是引入 Schema 迁移与显式同步协议 |
| **验证信任模型** | **新鲜快照摘要强绑定（Stale-on-Diff）**：隔离容器跑预配置 Profile，校验源码与配置摘要 | **采信 Agent 自述或布尔标志**：信任口头汇报或过期 `tests_passed=True` | 彻底封堵 Self-Report Bias 与验后改码 TOCTOU；代价是改码即须重验 |
| **并发写控制** | **双因子乐观锁 + 幂等键**：同步校验 `expected_revision` 与 `expected_snapshot`，配合 `idempotency_key + request_digest` | **盲目覆盖写（Blind Overwrite）**：后写直接覆盖前写，重发重复落库 | 拦住多端并发覆写与超时重发副作用；代价是写前必须先观测快照 |
| **上下文预算** | **必填 Fail-Loud + 可选裁剪留线索**：必填溢出抛 `ContextBudgetError`，可选项写入 `retrieval_clues` | **尾部暴力截断（`prompt[:N]`）**：超长一刀切 | 绝不静默阉割安全红线，且允许按需补拉；代价是调用方须显式分级 |
| **MCP 权限边界** | **单工作区 `ScopedBridge` + 只读/写分离**：锁死 `scope_digest`，`understanding` 严禁从 MCP 扫描写盘，高危留 CLI | **全能 Shell MCP**：暴露任意命令与全盘读写 | 将 Prompt 注入爆炸半径封死在单一工作区，双向 Schema + 帧限流防爆；代价是多一步显式 CLI 确认 |
| **交付与合入治理** | **四态分离门禁**：Prepared / Verified / Published / Merged 逐级校验，`merge_decision` 与 `execute_merge` 解耦 | **Issue 一键自动修并 Auto-Merge**：改完直接自动合入主干 | 可逆准备与不可逆生产变更严格分层，阻断项可审计；代价是引入显式人工复核 |

## 4. 六章精读地图与 Stage 3 模块对应

- **Chapter 1–2 → M07（代码库 AST 索引与规划-补丁闭环）**：基线锁定、`capabilities.py` 能力自检、`understanding.py` 静态理解与 `context/pack.py + budget.py` 预算引擎。
- **Chapter 3–4 → M08（隔离执行沙箱与独立验证反馈闭环）**：`tasks/external.py` 双因子乐观锁、`storage/store.py` SQLite v29 租约台账与 `verification/external.py` 隔离验证新鲜度判定。
- **Chapter 5–6 → M09 & M10（多智能体协同、安全交付与企业平台架构）**：`integrations/mcp.py` 七工具桥接、`web/workbench.py` 只读投影、`workflows/pipeline.py` 四态门禁与诚实简历沉淀。

## 5. 本地拉取、实验与自动化验收（双渠道）

本专题源码精读与全部 10 项契约验证均为**零外部依赖**（仅需 Python 3.9+ 与 `pytest`，无需 API Key、GitHub PAT 或 Docker）。任选以下任一渠道拉取代码：

### 方式一：公开教学仓库（GitHub）

```bash
git clone https://github.com/moyuan-teach/teach-reposteward.git
cd teach-reposteward

# 运行 10 项架构契约单元测试 & 生成标准验收报告
python3 -m pytest teach/tests/test_reposteward_contracts.py -v
python3 teach/reference/verify_extension.py
```

### 方式二：训练营 Git 网关（Bootcamp Git Gateway）

```bash
git clone https://cs.playoffer.cn/git/reposteward.git
cd reposteward

# 1. 在 teach/starter/ 完成 extension_lab.py 中 4 组 TODO 并自检
cd teach/starter && python3 verify.py

# 2. 回到根目录运行参考契约验证脚本，核对 Schema 2.0 报告
cd ../.. && python3 teach/reference/verify_extension.py
```

> 若直接在 `moyuan-teach` 主仓内学习，将上述 `teach/` 替换为 `content/projects/reposteward/` 即可。执行后产出 `verification-report.json`（`schema_version: "2.0"`, `score: 100.0`），配合你的源码边界笔记与最小扩展实验提交至 `/practice` 即可完成结课验收。
