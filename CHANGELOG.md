# 更新日志 / Changelog

本文件记录 **憨批排队机（Live Queue）** 的主要版本变更。下载便携包与校验值请前往 [GitHub Releases](https://github.com/Axcxz1/hanpi-live-queue/releases)。

---

## v1.1.5（2026-12-11 · 队列拖拽调序/设名次/取消置顶、OBS 智能公告与栏位开关及未登录黄标提醒）

### 新增与优化
- **队列拖拽重排、指定等待名次、取消置顶与一键取消全部固定**（[schema.sql](schema.sql)、[queue_core.py](queue_core.py)、[app.py](app.py)、[static/admin.html](static/admin.html)）：
  - 等待主队列新增 `manual_order` 统一人工位序与 `move` / `untop` / `clear_manual_order` 操作：非搜索筛选时按住手柄或卡片空白处可拖拽排序（不干扰卡片内昵称/UID 划选与输入框编辑），每行支持输入「等待第 `1~N` 位」直接调序（可跨越大航海及恢复优先用户锁定前列），支持单行「取消固定 / 取消置顶」及等待区顶部「取消全部固定」一键放回自动优先级排序；非首位固定用户仍支持通过 `top` 或房管弹幕 `置顶` 提至首位；全程无缝联动「撤销上一步」与持久化，推进服务或移入保留区自动清除人工顺位。
- **OBS 展示页智能滚动说明与栏位显隐开关（[Issue #2](https://github.com/Axcxz1/hanpi-live-queue/issues/2)）**（[queue_core.py](queue_core.py)、[static/admin.html](static/admin.html)、[static/overlay.html](static/overlay.html)）：
  - 顶部说明栏新增滚动方式：`auto` 智能判断（默认，文本能在可视宽度内完整展示时自动静态居中、不重复滚动；超出才启动跑马灯，并在 `off -> auto` 切换时先恢复单行再测量避免首帧误判）、`always` 始终滚动、`off` 关闭滚动（换行静态显示）；主列表可见区高度按前 `N` 行实际高度累加，混合备注行展示更准确。
  - 「OBS 展示布局与皮肤」新增 3 项开关：显示/隐藏顶部舰长与礼物统计栏、显示/隐藏观众身份头衔标签（关闭后昵称等自动左移补位）、备注前统一展示高亮 `备注：` 前缀。
- **`bilibili_web` 未登录 `SESSDATA` / `uid=0` 匿名打码黄标提醒与降噪**（[adapters/bilibili_web.py](adapters/bilibili_web.py)）：
  - 在保持连接状态绿灯不变的前提下，当未配置 `SESSDATA`、`/x/web-interface/nav` 返回未登录或长连接收到 `uid=0` 匿名排队弹幕 / 付费礼物事件时，自动在控制台顶栏绿灯旁亮起黄色健康徽章提示扫码登录，收到有效 `uid > 0` 事件后自动恢复（若有礼物解析异常则回退显示对应告警）；`op=8` 鉴权通过时合并健康状态单次广播，免费银瓜子 `SEND_GIFT_V2` 匿名包静默过滤、付费匿名礼物统一限频告警避免刷爆日志。
- **细节修复与边界加固**（[queue_core.py](queue_core.py)、[app.py](app.py)、[adapters/base.py](adapters/base.py)、[static/admin.html](static/admin.html)、[使用说明.txt](使用说明.txt)）：
  - `set_payment` 支持在「改身份/金额」中显式勾选取消指定礼物插队资格（未勾选且金额未改时保留指定礼物资格，金额归零则按是否勾选与实际门槛重算）；`v1.1.5` 撤销记录按 `threshold_scope="runtime"` 保存与校验当前生效门槛 `_current_threshold()`，并兼容 `v1.1.4` 存量撤销记录的构造期门槛口径；`_redact_log_tokens` 改为原地等字节脱敏以消除 Windows 继承日志句柄截断产生 `\x00` 空洞，热切换失败回滚 `config.json` 改用临时文件原子替换；`parse_queue_command()` 补充排除 `开服 / 关服 / 炸服 / 合服 / 换服` 等游戏闲聊词。

---

## v1.1.4（2026-12-05 · 「排队*服」无空格防呆、网页礼物健康徽章与排序查询优化）

### 新增与优化
- **无空格「`排队*服`」防呆识别**（[adapters/base.py](adapters/base.py)、[docs/rules.md](docs/rules.md)、[使用说明.txt](使用说明.txt)）：`parse_queue_command()` 保留原有 `排队` 与 `排队 + 空白 + 备注` 精确匹配的同时，额外识别以「`排队` + 1~6 个字母、数字或汉字 + `服`」开头（如 `排队b服`、`排队B服`、`排队官服`、`排队b服 12345`）的常见漏打空格区服写法，并排除 `舒服 / 客服 / 衣服 / 不服 / 征服` 等日常词汇与非队首聊天。
- **网页礼物静默协议漂移防误报监测与正交健康徽章**（[adapters/base.py](adapters/base.py)、[adapters/bilibili_web.py](adapters/bilibili_web.py)、[queue_core.py](queue_core.py)、[static/admin.html](static/admin.html)）：
  - `BaseAdapter` 缓存连接状态与 `health_note` 并提供去重 `set_health()`；`QueueCore.set_adapter_status()` 放行 `health_note`（不新增 `state` 枚举，保持绿灯连接态不变）。
  - `BilibiliWebAdapter` 剔除正常 `silver` 免费礼物干扰后，仅对连续未知币种或连续 `gold` 零元/空名/V2 空 `items` 异常触发顶栏独立黄色健康徽章提示，并在连续 20 条正常付费礼物后自动熄灭。
- **队列推进与房管目标解析查询优化**（[queue_core.py](queue_core.py)）：`_promote()` 与 `_resolve_mod_target()` 预取一次 `state = self._state()` 传给 `_sort_key(r, state)`，消除高排队人数下的 `app_state` 重复读取。

---

## v1.1.3（2026-12-04 · Docker 构建修复与全仓一致性/安全加固）

### 修复与加固
- **修复 Docker 构建上下文缺失 `requirements.txt`**（[.dockerignore](.dockerignore)、[.github/workflows/ci.yml](.github/workflows/ci.yml)）：在 `.dockerignore` 显式追加 `!requirements.txt` 放行依赖清单，避免 `Dockerfile` 构建失败，并在 CI 与单元测试补齐自动化校验。
- **队列迁移与规则门槛修复**（[queue_core.py](queue_core.py)、[app.py](app.py)、[static/admin.html](static/admin.html)）：
  - `_migrate_whitespace_uids()` 重插/合并 `pending_payments` 与 `queue_entries` 时完整保留并合并 `gift_priority_hit`。
  - 禁止将按金额礼物插队门槛设为 `0` 元，并在 `_is_amount_priority_hit()` / `_recompute_gift_tiers()` / `_drain_pending()` 兜底要求金额与门槛均大于 0；下调门槛后若开启接收则立即自动排空已达标缓冲用户。
  - `/api/admin/actions` 对 `set_payment` 强制要求携带 `expected_updated_at`，并加固 `app.py` 生命周期及热切换异常清理。
- **前端断线重连防旧实例倒灌与更新轮询闭环**（[static/common.js](static/common.js)、[update_checker.py](update_checker.py)、[static/admin.html](static/admin.html)）：
  - `common.js` 在 WS 重连期间继续拦截更早发起的滞留 HTTP 快照响应，避免旧 `instance_id` 状态回流；补齐 `tests/test_common_js.cjs` 回归用例。
  - `UpdateManager.check_once()` 将总墙钟超时覆盖至锁等待阶段；`save_update_preferences` 重开检查立即返回 `checking` 状态并触发前端续查轮询；`safe_release_url()` 严格校验路径边界防前缀碰撞与路径穿越。
- **适配器安全边界与 Windows 脚本一致性**（[adapters/base.py](adapters/base.py)、[adapters/bilibili_web.py](adapters/bilibili_web.py)、[adapters/bilibili.py](adapters/bilibili.py)、[启动憨批排队机.vbs](启动憨批排队机.vbs)、[停止憨批排队机.vbs](停止憨批排队机.vbs)）：扫码跨域请求逐跳验证受信任域名，严格校验服务端下发的 WSS 主机/端口及 Brotli 流式解压；VBS 精确按 `\windowsapps\` 目录段避开商店空壳，并为停止脚本统一补齐无头模式日志守卫。
- **文档同步**（[docs/rules.md](docs/rules.md)、[使用说明.txt](使用说明.txt)、[README.md](README.md)）：对齐保留区身份修改条件说明、启动失败弹窗文案及最新测试基线。

---

## v1.1.2（2026-12-04 · 启动器 0 参数热修与多项边界加固）

### 修复与加固
- **修复 `启动憨批排队机.vbs` 无参数双击「下标越界」**（[启动憨批排队机.vbs](启动憨批排队机.vbs)、[停止憨批排队机.vbs](停止憨批排队机.vbs)）：改写不短路的 `And` 条件为先判断 `WScript.Arguments.Count > 0` 再索引 `Arguments(0)`，并为自动化测试/E2E 统一提供无界面日志守卫（`LIVE_QUEUE_NO_BROWSER=1` / `LIVE_QUEUE_HEADLESS=1`）。
- **发布 E2E 纳入真实 0 参数 VBS 启停与防重开校验**（[scripts/verify_portable.py](scripts/verify_portable.py)、[tests/test_regressions.py](tests/test_regressions.py)）：在便携包验收中新增真实 0 参数 `启动憨批排队机.vbs` 拉起（含二次双击复用同 PID / 同 `instance_id`）及 `停止憨批排队机.vbs` 优雅关停日志校验。
- **更新检查墙钟总超时与前端有限次重试**（[update_checker.py](update_checker.py)、[static/admin.html](static/admin.html)）：后端整次拉取加入 `4.5s` `asyncio.wait_for` 总时限，前端在 `checking` 状态每 `1.5s` 最多续查 4 次并过滤组件卸载/关停/过期并发响应。
- **保存接入配置不丢弃 `update_check_enabled` 与 Docker 说明修正**（[app.py](app.py)、[README.md](README.md)）：`load_config()` 与 `_persist_config()` 显式保留手动配置中的 `update_check_enabled`，缺省时不凭空写入该键；Docker 文档明确要求首次启动前先写好 `"host": "0.0.0.0"` 与固定令牌。

---

## v1.1.1（2026-12-04 · 启动器预检补全）

### 修复与加固
- **VBS 启动器完整依赖探测与微软商店空壳拦截**（[启动憨批排队机.vbs](启动憨批排队机.vbs)、[tests/test_regressions.py](tests/test_regressions.py)）：
  - 在纯 VBS 源码无环境预检 `CanRunSourceDeps` 中补齐 `brotli` 探测（`import fastapi,uvicorn,httpx,websockets,segno,brotli`），防止缺少解压依赖延后到连上 B 站时才报错。
  - 新增 `ResolvePythonwPath` 遍历 `%PATH%` 解析实际命中的 `pythonw.exe` 路径，显式拦截 `WindowsApps` 微软商店空壳占位符，避免同步调用时弹出商店界面或阻塞卡死，并补充原生 `cscript.exe` 对比回归测试。

---

## v1.1.0（2026-12-04 · 重大体验、自动化与更新检查加固）

### 新增功能
- **房管 / 主播 / 白名单弹幕控队**：支持在直播间直接发弹幕执行 `下一位`、`完成`、`过号`、`恢复`、`捞`、`置顶`、`踢出`、`移除`、`暂停排队`、`恢复排队`，主播游戏全屏免切屏控队。
- **房管弹幕一键撤销与实时失败反馈**：授权且改变队列的弹幕操作纳入 `undo_action`（如 `mod:next`、`mod:resume` 连带礼物缓冲入队均可安全撤销）；无目标、重名、空服务位过号或被规则拒绝时向后台独立推送红框提醒且不破坏原撤销记录。
- **OBS 先开防白屏引导页 (`static/overlay-boot.html`)**：支持先启动直播姬/OBS 再启动排队机，本地引导页以全透明状态自动探测服务端并无缝跳转展示页。
- **OBS 展示令牌持久化门控**：`load_config()` 单独追踪 `_overlay_token_persistent`，未落盘写入 `config.json` 前拦截复制临时链接防重启 401（本地「OBS 实时预览」仍可直接使用）。
- **双状态指示与热切换隔离**：顶栏拆分为「控制台本地连接」与独立「B 站接入状态灯」（`op=8 && code=0` 鉴权通过方亮绿灯，断线附带脱敏错误码），热切换增加 `adapter_generation` 世代隔离，后台任务意外退出实时置红报错。
- **网页直连 `SEND_GIFT_V2` Protobuf 支持**：完整解析 B 站网页端新版礼物与盲盒多结果批量包。
- **保留区防插队开关与模式切换 UID 清理**：新增 `allow_free_hold` 控制普通粉丝能否进「过号保留区」；切换 `bilibili` / `bilibili_web` 时自动检测不兼容历史 UID（`open_id` vs 数字 UID）并支持一键清理。
- **控制台轻量版本更新检查与控制**（[version.py](version.py)、[update_checker.py](update_checker.py)、[app.py](app.py)、[static/admin.html](static/admin.html)）：
  - 服务启动后在后台异步只读查询 GitHub Releases 最新版本（4 秒超时、断网/限流静默忽略且绝不推送到 OBS 展示页）。
  - 检测到更高正式版本时仅在主播控制台顶部提示更新横幅，支持 **前往下载更新**、**不再提醒该版本**、**关闭更新提醒** 与 **本次暂不**；更新开关（`update_check_enabled`）与已忽略版本（`ignored_update_version`）持久化存储在 `queue.db` 的 `app_state` 表（[schema.sql](schema.sql)、[queue_core.py](queue_core.py) 自动迁移），可在「接入设置」底部随时恢复或点击「立即检查更新」。
- **工程化与自动化发布流水线升级**：拆出 [docs/rules.md](docs/rules.md)、新增控制台与四套皮肤预览图、补齐 [Dockerfile](Dockerfile) 与覆盖 `Python 3.10 / 3.11 / 3.12` 矩阵的 [CI](.github/workflows/ci.yml)、新增兼容 `v*/V*` 标签触发并校验 `APP_VERSION` 一致性后自动测试/Win64 打包/离线 E2E/算 `.sha256` 发布 Release 的 [release.yml](.github/workflows/release.yml) 与 `scripts/build_portable.py` / `scripts/verify_portable.py`，并同步更新 [使用说明.txt](使用说明.txt)。

### 修复与边界加固
- **WebSocket 统一绕过系统代理**：抽取共享 `ws_connect_kwargs()`，在 `websockets 15+` 显式传入 `proxy=None`（兼容旧版 `websockets 12+`），消除加速器/系统代理导致的 API 可通但长连接失败问题。
- **管理端快照单调时序 (`revision`, `live_seq`) 与严格乐观锁时间戳 (`_tick()`)**：防止迟到的 HTTP 轮询响应覆盖更晚到达的 WS 状态；`_tick()` 保证同毫秒连续变更严格递增（`last_time_ms + 1`），防止高频礼物下 `expected_updated_at` 乐观锁漏判并发冲突。
- **VBS 启动器纯原生环境预检**：[启动憨批排队机.vbs](启动憨批排队机.vbs) 在既无 `runtime\` 也无 `.venv\` 时由 VBS 原生层预先探测系统 Python 运行依赖，缺失环境时直接弹窗区分源码包与 `-win64.zip` 便携包，避免无 Python 或微软商店空壳占位符导致双击静默无反应。
- **非十进制 Unicode 昵称解析**：仅将 `.isdecimal()` 字符串视为位置编号，修复对 `²`、`①` 等特殊字符昵称发弹幕踢出/置顶时报 `ValueError` 的问题。
- **测试扩展**：新增 [tests/test_update_checker.py](tests/test_update_checker.py)、[tests/test_common_js.cjs](tests/test_common_js.cjs) 及并发、防白屏、VBS 预检与同毫秒 CAS 回归，全套 Python 测试增至 344 项（含参数化展开）。

---

## v1.0.0（2026-11-28 · 初版正式发布 · `93ad4b3` – `9851782`）

- 完整的 FastAPI + WebSocket + SQLite WAL 直播间排队核心，支持「正在服务 / 等待主队列 / 过号保留区」模型与全流程单步事务撤销。
- 支持 **B 站官方开放平台 (`bilibili`)**、**免审网页扫码直连 (`bilibili_web`)** 与 **离线体验 (`mock`)** 三模式首次接入向导及热切换。
- 支持大航海分级（舰长/提督/总督及 30 天 / 180 天 / 永久手动有效期）、礼物累计门槛、指定礼物、盲盒实付/开出双口径、SC 自动填备注及排队资格限制。
- OBS 透明展示页自带 **星梦冰蓝 / 雪白毛玻璃 / 暗夜赛博 / 暖金电竞** 四套皮肤、3 套预设、黄金比例字号滑块与自适应行高滚动。
- 内置 `tests/test_hostile.py` 内存库异常注入与千人压测自检、Windows 无黑框 VBS 启停脚本与 `SECURITY.md` 安全防泄密模板。
