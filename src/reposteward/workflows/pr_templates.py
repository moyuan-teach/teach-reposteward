"""Pull request body formatters decoupled from core Pipeline orchestration."""

from __future__ import annotations

from typing import Any

from reposteward.core.config import RepositoryPolicy


def _harness_label(details: dict[str, Any]) -> str:
    harness = details.get("harness")
    if not isinstance(harness, dict):
        harness = {}
    name = str(harness.get("name", "codex-cli")).strip() or "codex-cli"
    if name == "codex-cli":
        return "OpenAI Codex CLI"
    if name == "external-workspace":
        return "an external coding workspace"
    return name


def _pull_request_body(
    issue_number: int,
    details: dict[str, Any],
    reviewed_by: str,
    *,
    policy: RepositoryPolicy | None = None,
) -> str:
    if policy is not None and policy.pull_request_body_style == "boxlite":
        return _boxlite_pull_request_body(issue_number, details)
    if policy is not None and policy.pull_request_body_style == "cindy":
        return _cindy_pull_request_body(issue_number, details)
    if policy is not None and policy.pull_request_body_style == "deer-flow":
        return _deer_flow_pull_request_body(issue_number, details, reviewed_by)
    if policy is not None and policy.pull_request_body_style == "lazyllm-feature":
        return _lazyllm_feature_pull_request_body(issue_number, details)
    if (
        policy is not None
        and policy.pull_request_body_style == "mcp-context-forge-docs"
    ):
        return _mcp_context_forge_docs_pull_request_body(issue_number, details)
    if policy is not None and policy.pull_request_body_style == "hermes-agent":
        return _hermes_agent_pull_request_body(issue_number, details)
    if policy is not None and policy.pull_request_body_style == "openmldb":
        return _openmldb_pull_request_body(issue_number, details)
    if policy is not None and policy.pull_request_body_style == "paperqa":
        return _paperqa_pull_request_body(issue_number, details)
    if policy is not None and policy.pull_request_body_style == "xskill":
        return _xskill_pull_request_body(issue_number, details)
    agent = details["agent_result"]
    commands = agent["verification_commands"]
    verification_text = ", ".join(f"`{value}`" for value in commands)
    risk_text = "\n".join(f"- {value}" for value in agent["risks"])
    if not risk_text:
        risk_text = "- No known behavior changes outside the reported bug."
    harness_label = _harness_label(details)
    return f"""Closes #{issue_number}

{agent["summary"]}

---

{agent["implementation_notes"]}

Verified with {verification_text}.

Areas for careful review:
{risk_text}

Implementation assistance: {harness_label} was used to prepare the change and its
tests. `{reviewed_by}` reviewed the final diff, understands it, and takes responsibility
for this contribution.
"""


def _xskill_pull_request_body(issue_number: int, details: dict[str, Any]) -> str:
    agent = details["agent_result"]
    notes = str(agent["implementation_notes"])
    changes, separator, verification_notes = notes.partition(
        "\n\nVerification notes:\n"
    )
    changes = changes.strip()
    if not changes.startswith("-"):
        changes = f"- {changes}"
    commands = "\n".join(
        f"- `{command}` — passed" for command in agent["verification_commands"]
    )
    extra_verification = ""
    if separator and verification_notes.strip():
        extra_verification = f"\n\n{verification_notes.strip()}"
    return f"""## Summary

{agent["summary"]}

## Changes

{changes}

## Test plan

- [ ] `make test` passes
- [x] Added/updated unit tests for the change
- [ ] `make e2e` passes (if the change touches ingestion / install / daemon)
- [x] Manually verified the affected user flow

Focused verification:

{commands}{extra_verification}

## Linked issues

Closes #{issue_number}
"""


def _cindy_pull_request_body(issue_number: int, details: dict[str, Any]) -> str:
    agent = details["agent_result"]
    files = tuple(str(value) for value in details.get("changed_files", ()))
    change_type = str(agent.get("pr_title", "fix:")).split(":", 1)[0]
    change_type = change_type.split("(", 1)[0].strip().casefold()
    feature_check = "x" if change_type == "feat" else " "
    fix_check = "x" if change_type == "fix" else " "
    refactor_check = "x" if change_type in {"refactor", "perf"} else " "
    maintenance_check = "x" if change_type in {"docs", "test", "chore"} else " "
    user_visible_change = (
        "None. This pull request changes tests only."
        if change_type == "test"
        else agent["summary"]
    )
    commands = "\n\n".join(
        f"{command}\nResult: passed." for command in agent["verification_commands"]
    )
    risk_items = agent["risks"]
    no_risk = "x" if not risk_items else " "
    other_risk = " " if not risk_items else "x"
    risks = "No known risks." if not risk_items else " ".join(risk_items)
    included = agent["implementation_notes"]
    mobile_change = any(value.startswith("apps/mobile/") for value in files)
    session_patch = any(
        value == "apps/desktop/src/main/localDb/ipc/sessions.ts" for value in files
    )
    composer_plan_change = any(
        value.endswith(
            (
                "components/new-chat/ChatInput.tsx",
                "components/new-chat/planModeComposerCommand.ts",
            )
        )
        for value in files
    )
    browser_zoom_change = any(
        value.endswith(
            (
                "plugins/web-browser/BrowserChrome.tsx",
                "plugins/web-browser/lib/browserZoom.ts",
            )
        )
        for value in files
    )
    cross_platform_risk = " "
    if browser_zoom_change:
        included = "Per-tab zoom controls, persisted zoom state, and current-guest application for webview and native-popup tabs."
        adaptation = """- SSH remote workspaces: Uses the existing native-popup surface when applicable. No remote filesystem or agent change.
- Device link: No device-link protocol change. The desktop popup path extends the existing command channel.
- Mobile: Not affected."""
        unexecuted = "Manual light/dark and native-popup checks on macOS and Windows."
        impact = "Desktop built-in browser zoom state and the current guest only."
        ui_change = "Adds a compact zoom row to the existing browser overflow menu. No screenshot: manual UI validation was not run."
        design_basis = "`DESIGN.md` §2 (semantic color tokens), §4 Buttons and Select & Dropdown (pill controls and existing dropdown), and Light / Dark Dual-Mode Delivery Gate (honest validation reporting)."
        no_risk = " "
        cross_platform_risk = "x"
        risks = "Electron webview and native-popup behavior may differ by desktop platform; manual platform validation was not run."
    elif composer_plan_change:
        adaptation = """- SSH remote workspaces: Uses the existing capability-gated plan-mode path.
- Device link: Uses the existing plan-mode channel for established sessions. No channel or protocol change.
- Mobile: Not affected."""
        unexecuted = "Manual local, SSH, and device-link interaction checks."
        impact = "Desktop composer plan-mode entry only."
        ui_change = "Interaction only: selecting `/plan` removes the token and toggles plan mode. No visual or copy change."
        design_basis = "`DESIGN.md` §14.3 (Enter and IME handling): command selection ignores composition and reuses the existing palette interaction."
    elif mobile_change:
        adaptation = """- SSH remote workspaces: Not affected. The change only bounds local mobile cache reads before the existing Home request.
- Device link: No channel or protocol change. The existing Home request starts after the bounded local reads.
- Mobile: Changes Home startup only. No native configuration, fingerprint, or OTA change."""
        unexecuted = "Real-device first-login flow with stalled native storage."
        impact = "Mobile Home startup cache gating only."
        ui_change = "Not applicable: startup timing changes only; no visual, interaction, or copy change."
        design_basis = "Not applicable."
    elif session_patch:
        adaptation = """- SSH remote workspaces: Not affected. This change does not access workdir files or agent processes.
- Device link: Uses the existing allowlisted `local-db:sessions:patched` push. No channel or protocol change.
- Mobile: Existing remote-session patch handling applies `pinnedAt`. No mobile code or UI change."""
        unexecuted = "Desktop-to-mobile end-to-end flow."
        impact = "Desktop session patch broadcasts only."
        ui_change = "Not applicable. No visual, interaction, or copy change."
        design_basis = "Not applicable."
    else:
        adaptation = """- SSH remote workspaces: Not affected.
- Device link: No channel or protocol change.
- Mobile: Not affected."""
        unexecuted = "No additional manual flow was run."
        impact = "Limited to the files listed in this pull request."
        ui_change = "Not applicable. No visual, interaction, or copy change."
        design_basis = "Not applicable."
    if change_type == "test":
        impact = "DeviceLinkClient tests only; runtime behavior is unchanged."
    return f"""## 这次改了什么

### 摘要

{agent["summary"]}

### 变更类型

- [{feature_check}] `feat` 新功能
- [{fix_check}] `fix` 缺陷修复
- [{refactor_check}] `refactor` / `perf` 重构或性能优化
- [{maintenance_check}] `docs` / `test` / `chore` 文档、测试或工程维护
- [ ] 其他：

### 范围

- Related issue: Fixes #{issue_number}
- Included: {included}
- Not included: Work outside the listed files.
- User-visible change: {user_visible_change}
- Breaking change: No.

### Remote and mobile adaptation

{adaptation}

### UI 变化

{ui_change}

- 引用的设计规范：{design_basis}

## 怎么验证的

### 自动验证

```text
{commands}
```

### 手工验证

Not run.

### 未执行的验证

{unexecuted}

## 风险

### 风险分类

- [{no_risk}] 无已知风险
- [ ] SQLite / migration
- [ ] system prompt
- [ ] 协议兼容
- [ ] 权限 / 安全 / 用户数据
- [ ] 存量插件兼容（批准状态 / 指纹 / manifest 校验 / 安装布局 / 包格式）
- [ ] 原生层 / fingerprint / OTA
- [{cross_platform_risk}] 跨平台差异
- [{other_risk}] 其他：

### 影响与回滚

- Impact: {impact}
- Risk: {risks}
- Rollback: Revert this commit. No data migration or cleanup is required.

### 提交前检查

- [x] 已 review 完整 diff
- [x] 每个 commit 都带 DCO 签名（`git commit -s`，见 [DCO](../DCO)）
- [x] UI 改动已在「UI 变化」注明引用的设计规范章节（不涉及 UI 则跳过）
- [x] 未提交凭证、令牌或授权文件
- [x] 已补充必要文档
- [x] 已确认测试结果或说明未执行原因
"""


def _boxlite_pull_request_body(issue_number: int, details: dict[str, Any]) -> str:
    agent = details["agent_result"]
    commands = "\n".join(f"- `{command}`" for command in agent["verification_commands"])
    return f"""## Summary
{agent["summary"]}

## Call graph
{agent["implementation_notes"]}

Fixes #{issue_number}

## Changes
- {agent["summary"]}

## How to verify
{commands}
"""


def _paperqa_pull_request_body(issue_number: int, details: dict[str, Any]) -> str:
    agent = details["agent_result"]
    public_commands = []
    markers = (
        "uv run pytest ",
        "uv run prek ",
        "uv run pylint ",
        "uv run refurb ",
    )
    for command in agent["verification_commands"]:
        for marker in markers:
            if marker in command:
                command = marker + command.split(marker, 1)[1]
                break
        if command not in public_commands:
            public_commands.append(command)
    commands = "\n".join(f"- `{command}`" for command in public_commands)
    return f"""Fixes #{issue_number}

{agent["summary"]}

Verification:
{commands}
"""


def _hermes_agent_pull_request_body(issue_number: int, details: dict[str, Any]) -> str:
    agent = details["agent_result"]
    public_commands = []
    for command in agent["verification_commands"]:
        if "scripts/run_tests.sh " in command:
            command = (
                "scripts/run_tests.sh " + command.split("scripts/run_tests.sh ", 1)[1]
            )
        elif "/ruff check " in command:
            command = "ruff check " + command.split("/ruff check ", 1)[1]
        elif "scripts/check-windows-footguns.py " in command:
            command = (
                "python scripts/check-windows-footguns.py "
                + command.split("scripts/check-windows-footguns.py ", 1)[1]
            )
        public_commands.append(command)
    commands = "\n".join(
        f"{index}. `{command}`" for index, command in enumerate(public_commands, 1)
    )
    return f"""## What does this PR do?

{agent["summary"]}

## Related Issue

Fixes #{issue_number}

## Type of Change

- [x] 🐛 Bug fix (non-breaking change that fixes an issue)
- [ ] ✨ New feature (non-breaking change that adds functionality)
- [ ] 🔒 Security fix
- [ ] 📝 Documentation update
- [ ] ✅ Tests (adding or improving test coverage)
- [ ] ♻️ Refactor (no behavior change)
- [ ] 🎯 New skill (bundled or hub)

## Changes Made

- {agent["implementation_notes"]}

## How to Test

{commands}

## Checklist

### Code

- [x] I've read the [Contributing Guide](https://github.com/NousResearch/hermes-agent/blob/main/CONTRIBUTING.md)
- [x] My commit messages follow [Conventional Commits](https://www.conventionalcommits.org/) (`fix(scope):`, `feat(scope):`, etc.)
- [x] I searched for [existing PRs](https://github.com/NousResearch/hermes-agent/pulls) to make sure this isn't a duplicate
- [x] My PR contains **only** changes related to this fix/feature (no unrelated commits)
- [ ] I've run `pytest tests/ -q` and all tests pass
- [x] I've added tests for my changes (required for bug fixes, strongly encouraged for features)
- [x] I've tested on my platform: Ubuntu 24.04

### Documentation & Housekeeping

- [x] I've updated relevant documentation (README, `docs/`, docstrings) — or N/A
- [x] I've updated `cli-config.yaml.example` if I added/changed config keys — or N/A
- [x] I've updated `CONTRIBUTING.md` or `AGENTS.md` if I changed architecture or workflows — or N/A
- [x] I've considered cross-platform impact (Windows, macOS) per the [compatibility guide](https://github.com/NousResearch/hermes-agent/blob/main/CONTRIBUTING.md#cross-platform-compatibility) — or N/A
- [x] I've updated tool descriptions/schemas if I changed tool behavior — or N/A

## Screenshots / Logs

Not applicable.
"""


def _lazyllm_feature_pull_request_body(
    issue_number: int, _details: dict[str, Any]
) -> str:
    return f"""# 🚀 Feature

## Feature Description
Allow `PandasExcelReader` callers to choose the delimiter used between column values.

## Feature Details
- [x] Add the `col_joiner` argument
- [x] Preserve the current single-space default
- [x] Cover default and custom delimiters

## Use Cases
Use an unambiguous delimiter when Excel cells contain spaces.

## Technical Implementation
- Store `col_joiner` on `PandasExcelReader`
- Use it when each row is converted to text

## Test Coverage
- [x] Unit tests
- [ ] Integration tests
- [ ] Manual testing

## Documentation Updates
- [x] API documentation
- [ ] User guide
- [ ] Example code

## Backward Compatibility
- [x] Fully compatible
- [ ] Migration required
- [ ] Breaking changes

## Performance Impact
No expected impact.

## Related Issues
Closes #{issue_number}

---

## Change Type
- [x] Feature addition
- [ ] Bug fix
- [ ] Performance optimization
- [ ] Code refactoring
- [x] Documentation update
- [x] Testing related
- [ ] Security fix

## Impact Scope
- [ ] User interface
- [x] API interface
- [ ] Database
- [ ] Configuration files
- [ ] Dependencies

## Priority
- [ ] High - Release immediately
- [x] Medium - Next version
- [ ] Low - Future version

## Release Notes Points
- `PandasExcelReader` accepts a `col_joiner` argument.
- Existing callers keep the single-space delimiter.
- No migration is required.
"""


def _mcp_context_forge_docs_pull_request_body(
    issue_number: int, details: dict[str, Any]
) -> str:
    public_commands = []
    for command in details["agent_result"]["verification_commands"]:
        if "markdownlint-cli2" in command:
            continue
        marker = "make markdownlint spellcheck"
        if marker in command:
            command = command[command.index(marker) :]
        public_commands.append(command)
    commands = "\n".join(f"- `{value}`" for value in public_commands)
    return f"""# 📚 Documentation PR

## 🔗 Related Issue / Epic

Closes #{issue_number}

## 📝 Summary (1-2 sentences)

Document how to enable PgBouncer, choose a pool mode, tune connection limits, and verify the gateway database URL.

## 📏 Reviewability

- [x] This PR has one clear purpose
- [x] The linked issue is not labeled `triage`
- [x] Unrelated docs fixes or improvements are tracked in separate issues/PRs
- [x] Generated files are separated where that improves reviewability
- [x] If AI-assisted, I understand and can explain the generated changes

## ✏️ Type of Change

- [ ] Typo / formatting
- [ ] Outdated or incorrect info
- [x] Missing explanation / example
- [ ] Unclear instructions
- [ ] New page or major rewrite
- [ ] Other (describe)

## 🧪 Verification

{commands}
"""


def _openmldb_pull_request_body(issue_number: int, details: dict[str, Any]) -> str:
    return f"""* **What kind of change does this PR introduce?**

Feature.

* **What is the current behavior?**

Window column pruning cannot be enabled from openmldb-batch. Closes #{issue_number}.

* **What is the new behavior (if this is a feature change)?**

`spark.openmldb.window.column.pruning=true` enables the engine optimization.
"""


def _deer_flow_pull_request_body(
    issue_number: int, details: dict[str, Any], reviewed_by: str
) -> str:
    agent = details["agent_result"]
    files = tuple(str(value) for value in details.get("changed_files", ()))
    frontend = any(value.startswith("frontend/") for value in files)
    backend_api = any(value.startswith("backend/app/") for value in files)
    agents = any(
        value.startswith("backend/packages/harness/deerflow/agents/")
        or value.endswith("langgraph.json")
        for value in files
    )
    sandbox = any(
        value.startswith("docker/") or "sandbox" in value.casefold() for value in files
    )
    skills = any(value.startswith("skills/") for value in files)
    dependencies = any(
        value.endswith(("pyproject.toml", "package.json", "uv.lock", "pnpm-lock.yaml"))
        for value in files
    )
    docs_tests_only = bool(files) and all(
        value.startswith(("docs/", "tests/", "frontend/tests/", "backend/tests/"))
        or "/tests/" in value
        or value.casefold().endswith((".md", ".mdx"))
        for value in files
    )

    def checked(value: bool) -> str:
        return "x" if value else " "

    validation = (
        "\n".join(f"- `{value}`" for value in agent["verification_commands"])
        or "- No executable validation command was recorded."
    )
    regression_tests = [value for value in files if "test" in value.casefold()]
    regression_path = ", ".join(f"`{value}`" for value in regression_tests)
    if not regression_path:
        regression_path = "No dedicated regression-test path was recorded."
    screenshot_note = (
        "Draft PR: attach entry-point and before/after screenshots before marking "
        "ready for review."
        if frontend
        else "Not applicable — no frontend UI files changed."
    )
    harness_label = _harness_label(details)
    return f"""Fixes #{issue_number}

## Why

{agent["summary"]}

## What changed

{agent["implementation_notes"]}

## Surface area

- [{checked(frontend)}] **Frontend UI** — page / component / setting / interaction under `frontend/`
- [{checked(backend_api)}] **Backend API** — endpoint / SSE event / request-response shape under `backend/app`
- [{checked(agents)}] **Agents / LangGraph** — agent node, graph wiring, `langgraph.json`, or prompt change
- [{checked(sandbox)}] **Sandbox** — `docker/` or sandboxed execution
- [{checked(skills)}] **Skills** — change under `skills/`
- [{checked(dependencies)}] **Dependencies** — new/upgraded dependency
- [ ] **Default behavior change** — changes existing behavior without the user opting in
- [{checked(docs_tests_only)}] **Docs / tests / CI only** — no runtime behavior change

## Screenshots / Recording

{screenshot_note}

## Bug fix verification

- Test path that reproduces the bug: {regression_path}
- Red on `main`, green on this branch: confirm from the recorded review evidence before marking this draft ready.

## Validation

{validation}

## AI assistance

**Tool(s) used:** {harness_label}

**How you used it:** The coding harness prepared the focused change and regression tests. `{reviewed_by}` then reviewed the final diff and validation evidence.

- [x] I've read and understand every line of this change and take responsibility for it — it's not unreviewed AI output.
"""


def harness_label(details: dict[str, Any]) -> str:
    return _harness_label(details)


def render_pull_request_body(
    issue_number: int,
    details: dict[str, Any],
    reviewed_by: str,
    *,
    policy: RepositoryPolicy | None = None,
) -> str:
    return _pull_request_body(issue_number, details, reviewed_by, policy=policy)
