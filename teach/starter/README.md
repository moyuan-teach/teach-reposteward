# RepoSteward · Coding Agent 控制面扩展实战（Starter 脚手架）

本脚手架配套 RepoSteward 6 章深度源码精读，采用「阅读真实源码基线 `a5b80fb1` + 动手实现核心控制面契约」双轨模式。

## 快速开始

1. 完成 `extension_lab.py` 中的 4 组 `TODO`：
   - **Ch2**：`assemble_context_pack()` —— 必填溢出报错 + 可选项按预算裁剪与补取线索（`retrieval_clues`）
   - **Ch3**：`TaskLedgerState.save_checkpoint()` —— 乐观锁版本/快照校验与幂等重放
   - **Ch4**：`VerificationEvidence.evaluate_applicability()` —— 源码/Profile 摘要强绑定，代码变动即刻失效
   - **Ch6**：`evaluate_delivery_gate()` —— 严格隔离 `prepared` / `verified` / `pr_published` / `can_merge` 四态门禁
2. 本地运行测试与验收报告：
   ```bash
   python3 -m pytest ../tests/test_reposteward_contracts.py -v
   python3 verify.py
   ```
3. 将生成的 `verification-report.json`（Schema 2.0）随你的仓库链接提交至平台 `/practice` 进入教研 Rubric 评审。
