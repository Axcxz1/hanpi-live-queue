# 更新日志 / Changelog

本文件记录 **憨批排队机（Live Queue）** 的主要版本变更。下载便携包与校验值请前往 [GitHub Releases](https://github.com/Axcxz1/hanpi-live-queue/releases)。

---

## v1.2.0（2026-12-04 · 启动检查更新与自动化发版完善）

### 新增功能
- **控制台轻量版本更新检查与控制**（[version.py](version.py)、[update_checker.py](update_checker.py)、[app.py](app.py)、[static/admin.html](static/admin.html)）：
  - 服务启动后在后台异步只读查询 GitHub Releases 最新版本（4 秒超时、断网/限流静默忽略且绝不推送到 OBS 展示页）。
  - 检测到更高正式版本时仅在主播控制台顶部提示更新横幅，支持 **前往下载更新**、**不再提醒该版本**、**关闭更新提醒** 与 **本次暂不**；更新开关（`update_check_enabled`）与已忽略版本（`ignored_update_version`）持久化存储在 `queue.db` 的 `app_state` 表（[schema.sql](schema.sql)、[queue_core.py](queue_core.py) 自动迁移），可在「接入设置」底部随时恢复或点击「立即检查更新」。
- **发版版本号单一事实源门控**（[version.py](version.py)、[.github/workflows/release.yml](.github/workflows/release.yml)）：打 `v*` 标签自动发布时校验代码 `APP_VERSION` 与 Tag 一致，防止升级提示错位。

### 工程与发布流水线加固
- **Release Tag 大小写兼容与文件名归一化**（[.github/workflows/release.yml](.github/workflows/release.yml)、[scripts/build_portable.py](scripts/build_portable.py)）：触发器与发布门控同时兼容 `v*` 与 `V*`，构建时自动将 `V1.x.y` 前缀归一化为小写 `v1.x.y`，防止大小写差异导致发布流水线静默跳过；后续统一采用小写 `v*` 标签发版。
- **CI Python 多版本兼容矩阵**（[.github/workflows/ci.yml](.github/workflows/ci.yml)）：将测试工作流扩展为 `Python 3.10 / 3.11 / 3.12` 并行矩阵（`fail-fast: false`），让 [README.md](README.md) 声明的 `Python 3.10+` 兼容区间获得持续机器验证。
- **文档口径与历史记录同步**（[README.md](README.md)、[CHANGELOG.md](CHANGELOG.md)、[使用说明.txt](使用说明.txt)）：将测试基线说明下移至测试章节并注明“含参数化展开”，同时补全 `v1.1.0`（`2026-12-04`）与 `v1.0.0`（`2026-11-28`）准确发布日期。

---

## v1.1.0（2026-12-04 · 重大体验与稳定性加固）

### 新增功能
- **房管 / 主播 / 白名单弹幕控队**：支持在直播间直接发弹幕执行 `下一位`、`完成`、`过号`、`恢复`、`捞`、`置顶`、`踢出`、`移除`、`暂停排队`、`恢复排队`，主播游戏全屏免切屏控队。
- **房管弹幕一键撤销与实时失败反馈**：授权且改变队列的弹幕操作纳入 `undo_action`（如 `mod:next`、`mod:resume` 连带礼物缓冲入队均可安全撤销）；无目标、重名、空服务位过号或被规则拒绝时向后台独立推送红框提醒且不破坏原撤销记录。
- **OBS 先开防白屏引导页 (`static/overlay-boot.html`)**：支持先启动直播姬/OBS 再启动排队机，本地引导页以全透明状态自动探测服务端并无缝跳转展示页。
- **OBS 展示令牌持久化门控**：`load_config()` 单独追踪 `_overlay_token_persistent`，未落盘写入 `config.json` 前拦截复制临时链接防重启 401（本地「OBS 实时预览」仍可直接使用）。
- **双状态指示与热切换隔离**：顶栏拆分为「控制台本地连接」与独立「B 站接入状态灯」（`op=8 && code=0` 鉴权通过方亮绿灯，断线附带脱敏错误码），热切换增加 `adapter_generation` 世代隔离，后台任务意外退出实时置红报错。
- **网页直连 `SEND_GIFT_V2` Protobuf 支持**：完整解析 B 站网页端新版礼物与盲盒多结果批量包。
- **保留区防插队开关与模式切换 UID 清理**：新增 `allow_free_hold` 控制普通粉丝能否进「过号保留区」；切换 `bilibili` / `bilibili_web` 时自动检测不兼容历史 UID（`open_id` vs 数字 UID）并支持一键清理。
- **工程化配套升级**：拆出 [docs/rules.md](docs/rules.md)、新增控制台与四套皮肤预览图、补齐 [Dockerfile](Dockerfile) 与 [GitHub Actions CI](.github/workflows/ci.yml)、新增打 `v*` 标签自动测试/构建/E2E 验收/算校验值并发布 GitHub Release 的 [release.yml](.github/workflows/release.yml) 与 `scripts/build_portable.py` / `scripts/verify_portable.py`，并同步更新 [使用说明.txt](使用说明.txt)。

### 修复与边界加固
- **WebSocket 统一绕过系统代理**：抽取共享 `ws_connect_kwargs()`，在 `websockets 15+` 显式传入 `proxy=None`（兼容旧版 `websockets 12+`），消除加速器/系统代理导致的 API 可通但长连接失败问题。
- **管理端快照单调时序 (`revision`, `live_seq`)**：防止迟到的 HTTP 轮询响应覆盖更晚到达的 WS 状态；对结构合法的迟到旧 HTTP 响应静默忽略，保留既有 HTTP 备用可用状态不误禁用按钮。
- **非十进制 Unicode 昵称解析**：仅将 `.isdecimal()` 字符串视为位置编号，修复对 `²`、`①` 等特殊字符昵称发弹幕踢出/置顶时报 `ValueError` 的问题。
- **测试扩展**：新增 [tests/test_common_js.cjs](tests/test_common_js.cjs) 及多项并发、防白屏与适配器回归，全套 Python 测试增至 335 项。

---

## v1.0.0（2026-11-28 · 初版正式发布 · `93ad4b3` – `9851782`）

- 完整的 FastAPI + WebSocket + SQLite WAL 直播间排队核心，支持「正在服务 / 等待主队列 / 过号保留区」模型与全流程单步事务撤销。
- 支持 **B 站官方开放平台 (`bilibili`)**、**免审网页扫码直连 (`bilibili_web`)** 与 **离线体验 (`mock`)** 三模式首次接入向导及热切换。
- 支持大航海分级（舰长/提督/总督及 30 天 / 180 天 / 永久手动有效期）、礼物累计门槛、指定礼物、盲盒实付/开出双口径、SC 自动填备注及排队资格限制。
- OBS 透明展示页自带 **星梦冰蓝 / 雪白毛玻璃 / 暗夜赛博 / 暖金电竞** 四套皮肤、3 套预设、黄金比例字号滑块与自适应行高滚动。
- 内置 `tests/test_hostile.py` 内存库异常注入与千人压测自检、Windows 无黑框 VBS 启停脚本与 `SECURITY.md` 安全防泄密模板。
