# 贡献指南

感谢你愿意帮「话题触发静默」变得更好；提交 Issue 或 PR 之前，请先看这份说明

## 提交 Issue

### 先搜索，再提交

- 提交前先搜索已有的 [Issues](https://github.com/Garrion233/maibot-topic-silence-guard/issues)，确认没有人提过相同或相似的问题
- 先看 [README](README.md) 和 [更新日志](CHANGELOG.md)
- 使用咨询、安装或部署求助，请去 [MaiBot 的 Discussions](https://github.com/Mai-with-u/MaiBot/discussions) 或查阅 [官方文档](https://docs.maibot.chat)
- 本仓库的 Issue 只用来反馈「话题触发静默」插件的 Bug 和功能建议
- MaiBot 本体或官方 WebUI 的问题请去 [MaiBot 仓库](https://github.com/Mai-with-u/MaiBot/issues)

### 请使用模板

- Bug 用 [Bug 报告](https://github.com/Garrion233/maibot-topic-silence-guard/issues/new?template=bug_report.yml) 模板
- 新功能或改进建议用 [功能建议](https://github.com/Garrion233/maibot-topic-silence-guard/issues/new?template=feature_request.yml) 模板
- **一个 Issue 只写一个问题**，多个问题请分开提交
- 请把模板里的必填项写完；只有一句话、没写版本和复现步骤的 Issue，可能没办法排查

### Bug 报告里请写清楚

- 插件版本（比如 `0.3.0`），以及 MaiBot 版本
- 系统环境（Windows 11、Ubuntu 24.04 等）和安装方式
- 实际发生了什么、你本来期望什么
- 尽量完整的复现步骤
- 相关日志或截图；配置片段请先去掉 Token、QQ 号、本机路径等隐私信息

如果用的是开发版或自己修改过的代码，请写上对应的分支和 commit；并且先确认最新版本里是否还能复现

### 标签

不用自己纠结标签；维护者会按情况打上 `bug`、`enhancement`、`rule enhancements`、`admin experience`、`upstream` 等已有标签

## Pull Request

### 分支模型

- `dev`：日常开发集成分支；Bug 修复、新功能、文档改进等 PR 请以 `dev` 为目标分支
- `main`：稳定/发版分支，只接受维护者从 `dev` 拉出的 `release/*` 发版 PR；禁止直接 push
- 贡献者请从最新的 `dev` 拉自己的分支（例如 `fix/...`、`feat/...`），完成后向 `dev` 提 PR
- 不要直接向 `main` 或 `dev` 推送；所有改动通过 PR 合并，发版由维护者从 `dev` 建 `release/*` 分支，向 `main` 提发版 PR

### 合并规则

- 新功能请先在 Issue 里讨论确认，并在 PR 描述里用 `Fixes #123` 或 `Closes #123` 关联
- 一个 PR 只做一件事，别把无关重构、格式化混进来
- 合并前需要维护者 review 通过
- 所有 PR 合并都使用 **Squash and merge**，合并后自动删除来源分支；不要删 `dev`
- PR 标题就是最终提交标题，请用 [Conventional Commits](https://www.conventionalcommits.org/) 的格式：`<type>(<scope>): <简短描述>`；常用 type：`feat`、`fix`、`docs`、`refactor`、`test`、`chore`、`ci`
- 版本号、`_manifest.json` 的 version 和 GitHub Release 由维护者统一处理；普通 PR 不需要改版本号或打 tag

### 本地验证

请在装有 MaiBot 依赖的 Python 环境（比如 MaiBot 的 `.venv`）里跑测试：

```bash
python -B -m unittest discover -s tests
```

在 PR 描述里写清楚你跑了什么命令、结果如何；改了用户可见的文字、配置字段或行为时，记得同步 README / CHANGELOG

不要提交 `config.toml`、`state.json`、`logs/`、`__pycache__` 等本机运行文件

### AI 使用披露

欢迎用 AI 帮助开发和排查问题，但请在 PR 模板里如实选择「未使用 AI」「AI 辅助」或「AI 主导」，并写清楚你如何理解和验证这些改动

请不要提交无人值守、批量自动生成的 Issue 或 PR 内容；提交前请逐行看懂你改的内容，并在本地实际验证

### Review

维护者会尽量给出具体反馈；标了 `nit:` 的评论属于可选建议，其他问题请修改后回复，不要急着把未解决的讨论关掉

## 许可

本项目使用 [MIT License](LICENSE)；向本仓库提交代码或文档，即表示你同意按该协议提供

---

参考了 [MaiBot](https://github.com/Mai-with-u/MaiBot)、[animeko](https://github.com/open-ani/animeko) 和 [Wandscape](https://github.com/CheesePaste/Wandscape) 的贡献规范
