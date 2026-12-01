# RepoSteward · 契约验证与扩展参考实现

本目录提供与 RepoSteward 基线源码（`a5b80fb1d05802f227761d9b2ba78fb875159911`）核心工程不变量一一对应的可执行契约参考与自动化验收脚本：

- `verify_extension.py`：包含 Context Pack 预算引擎、Checkpoint 乐观锁与幂等核验、独立验证证据新鲜度判定、MCP 七工具边界校验、PR 四态交付门禁以及 `verification-report.json` 报告生成器。
- `../tests/test_reposteward_contracts.py`：10 项 pytest 架构契约测试，无需模型密钥与 Docker 即可验证全部核心边界。

## 快速运行

```bash
python3 -m pytest ../tests/test_reposteward_contracts.py -v
python3 verify_extension.py
```
