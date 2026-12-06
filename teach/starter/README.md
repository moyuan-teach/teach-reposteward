# RepoSteward · 本地实战实验手册（Starter Lab）

配套 **RepoSteward · Coding Agent 生产控制面** 8 章源码精读，采用「基线 `a5b80fb1` 拆解 + 补全 4 组核心契约」双轨模式；全部 13 项契约测试与 `starter/verify.py` 均零外部依赖，本地开箱可跑。

## 1. 工作目录与环境自检

> **统一交付根目录约定**：以下所有命令均在**项目交付根目录**执行（同时包含 `starter/` 与 `tests/`）：
> - 下载 `starter.zip` 解压后：直接进入解压根目录即可。
> - 克隆独立公开仓（`teach-reposteward`）：进入仓库根目录即可。
> - 在平台 Monorepo 中练习：先执行 `cd content/projects/reposteward`。
> - 跨平台提示：Windows PowerShell/CMD 直接运行 `python`；macOS/Linux 如无 `python` 别名可用 `python3` 替代。

```bash
python --version && python -m pytest --version
```

- `starter/extension_lab.py`：含 `EXPECTED_COMMIT`、`EXPECTED_MCP_TOOLS`、`canonical_digest()` 与数据模型，需完成 4 组 `TODO`。
- `starter/verify_extension.py`：桥接你的 `starter/extension_lab.py` 与 `starter/verify.py`，供 `tests/test_reposteward_contracts.py` 直接测试 `starter/`（无需 `reference/`）。
- `starter/verify.py`：默认测试 `starter/` 并输出 Schema 2.0 报告 `./verification-report.json`。
- `snapshot/`：基线 `a5b80fb1` 的核心源码模块（只读精读，完整仓库中内置）。
- `tests/test_reposteward_contracts.py`：13 项契约单测（12 项领域契约 + 1 项真实报告核验，默认测 `starter/`）。

## 2. Chapter 1–8 实现路线图

| 章节 | 源码对照（`snapshot/`） | `starter/extension_lab.py` 动手任务与不变量 |
| --- | --- | --- |
| **Ch1** | `cli.py`、`capabilities.py`、`understanding.py` | 核对 `EXPECTED_COMMIT` 与 13 模块；梳理只读自省与过期扣留（`stale`）边界 |
| **Ch2** | `context/pack.py`、`context/budget.py` | 实现 `assemble_context_pack()`：必填超限抛 `ContextBudgetOverflowError`；可选项留 `retrieval_clues` |
| **Ch3** | `tasks/external.py`、`storage/store.py` | 实现 `TaskLedgerState.save_checkpoint()`：先幂等查重，再双因子乐观锁；恒设 `verified=False` |
| **Ch4** | `verification/external.py` | 实现 `VerificationEvidence.evaluate_applicability()`：按源码 → Profile → `passed` 顺序判新鲜度 |
| **Ch5** | `integrations/mcp.py` | 核对 7 类 `EXPECTED_MCP_TOOLS` 权限矩阵、`ScopedBridge` 作用域锁与 `_BoundedInput` |
| **Ch6** | `web/workbench.py`、`workflows/pipeline.py` | 实现 `evaluate_delivery_gate()`：绝不轻信 `agent_claimed_done`，严格切分四态并输出 `blockers` |
| **Ch7** | `integrations/a2a/`、`integrations/operation_api.py` | 核对 A2A 只读边界、`ReportAgent` 与 Operation API 七动作 Schema 契约 |
| **Ch8** | `evaluation/`、`maintenance/batch.py`、`maintenance/capacity.py` | 核对评测基准不变量、批次调度依赖阻塞与容量治理契约 |

## 3. 分章测试与验收命令（交付根目录执行）

> **默认目标契约**：`tests/test_reposteward_contracts.py` 与 `starter/verify.py` 默认**始终测试 `starter/`**（零静默回退）。仅在包含 `reference/` 的完整仓库中核对参考基线时，才显式指定 `MOYUAN_TEST_TARGET=reference` 或 `--target reference`。

```bash
# 分章测试（默认测试 starter/）
python -m pytest tests/test_reposteward_contracts.py -k "snapshot or understanding" -v      # Ch1
python -m pytest tests/test_reposteward_contracts.py -k "context_pack" -v                   # Ch2
python -m pytest tests/test_reposteward_contracts.py -k "checkpoint" -v                     # Ch3
python -m pytest tests/test_reposteward_contracts.py -k "verification_freshness" -v         # Ch4
python -m pytest tests/test_reposteward_contracts.py -k "mcp" -v                            # Ch5
python -m pytest tests/test_reposteward_contracts.py -k "delivery_gate or verify_extension" -v  # Ch6
python -m pytest tests/test_reposteward_contracts.py -k "a2a" -v                            # Ch7
python -m pytest tests/test_reposteward_contracts.py -k "benchmark or maintenance" -v       # Ch8

# 全量 13 项测试 + 生成 Schema 2.0 验收报告（./verification-report.json）
python -m pytest tests/test_reposteward_contracts.py -v
python starter/verify.py
```

在包含 `reference/` 的仓库中核对参考基线（写出独立 `verification-report.reference.json`，不覆盖你的报告）：

```bash
# macOS / Linux
MOYUAN_TEST_TARGET=reference python -m pytest tests/test_reposteward_contracts.py -v
python starter/verify.py --target reference

# Windows PowerShell
$env:MOYUAN_TEST_TARGET="reference"; python -m pytest tests/test_reposteward_contracts.py -v
python starter/verify.py --target reference
```

达标后（`passed: true, score: 100.0, target: "starter"`），将 `verification-report.json` 随仓库提交至平台 `/practice`。

## 4. 四维评分标准（Rubric，满分 100 分）

| 维度（`rubric.id`） | 权重 | 核心考核标准 |
| --- | --- | --- |
| `snapshot-and-understanding` | 25 分 | 锁定 `a5b80fb1` 与 13 模块，厘清 CLI 能力边界与 AST 新鲜度机制（Ch1 全绿） |
| `context-and-checkpoint-contract` | 25 分 | 必填溢出 Fail-Loud + `retrieval_clues`；双因子乐观锁与幂等重放（Ch2/3 全绿） |
| `verification-freshness-and-mcp` | 25 分 | Stale-on-Diff 新鲜度强绑定；MCP 7 工具权限矩阵、帧限流与 A2A/Operation API 边界（Ch4/5/7 全绿） |
| `delivery-boundary-and-report` | 25 分 | 四态门禁隔离（零信任自述）、基准/批处理契约与 Schema 2.0 满分报告（Ch6/8 全绿） |

## 5. 常见排障提示

- **`token_budget=True` 未抛 `ValueError`**：用 `type(token_budget) is not int or token_budget < 16`（勿用 `isinstance`）。
- **幂等重试 Checkpoint 误报冲突**：首次落账后 `revision` 已递增，必须**先查 `idempotency_index`** 再校乐观锁。
- **`status="failed"` 误设 `applicable=False`**：最新快照失败证据仍有效，应返 `applicable=True, freshness="fresh", allows_merge=False`。
- **`agent_claimed_done=True` 误放行**：`verified_fresh` 仅取决于 `evidence.evaluate_applicability(...)["allows_merge"]`。
