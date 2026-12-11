# 憨批排队机 / Live Queue

[![CI](https://github.com/Axcxz1/hanpi-live-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/Axcxz1/hanpi-live-queue/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776ab.svg)](requirements.txt)

**面向互动直播间的开源排队机。解压即用、零配置可离线体验，打游戏免切屏房管弹幕控队，先开直播姬再开排队机也不白屏。**

> 作者：[**B站UP 一个憨批_**](https://space.bilibili.com/3690970075891954) ｜ 使用演示与 B 站动态交流见主页，问题/建议见 [GitHub Issues](https://github.com/Axcxz1/hanpi-live-queue/issues)

---

## 效果预览

![新版主播控制台界面](docs/images/admin-console.png)

| 星梦冰蓝（默认） | 暗夜赛博（窄框推荐） | 雪白毛玻璃 | 暖金电竞 |
| :---: | :---: | :---: | :---: |
| ![星梦冰蓝](docs/images/overlay-starlight.png) | ![暗夜赛博](docs/images/overlay-cyber.png) | ![雪白毛玻璃](docs/images/overlay-glass.png) | ![暖金电竞](docs/images/overlay-gold.png) |

---

## 实播使用情况与设计由来

官方排队机的规则和展示自由度有限，满足不了自己直播间的实际需求，索性动手做了一套**可以按自己需求自由修改、持续扩展**的自用排队工具。`2026-11-28` 首发开源后，圈内十多位主播陆续拿去真实开播使用，单场最高跑过**四五十人同时排队**；下面这些关键细节都是从实播踩坑和主播反馈里磨出来的：

- **房管与主播弹幕控队**（来自其他合作主播的实播反馈）：打游戏全屏时切屏点控制台极易误操作，于是直接做出房管弹幕执行 `下一位 / 过号 / 恢复 / 置顶 / 踢出` 并支持联动一键撤销。
- **先开直播姬再开排队机防白屏**（高频操作痛点）：开播常先开直播姬/OBS 再启动排队机导致网页源白屏或临时令牌重启 401，因此做了 `overlay-boot.html` 全透明自动探活引导页与未落盘令牌复制拦截。
- **真实网络代理与礼物协议兼容**：针对直播电脑开加速器打断长连接、B 站网页端升级 `SEND_GIFT_V2` Protobuf 及盲盒定价争议，补齐了全链路代理旁路、盲盒实付/开出双口径与窄框自适应防截断。

欢迎正在用的主播和朋友多反馈体验、多提改进意见（可随时在 [GitHub Issues](https://github.com/Axcxz1/hanpi-live-queue/issues) 或 B 站评论区留言），如果觉得有帮助也欢迎帮忙点个右上角 **Star ⭐**，我会继续收集大家的建议持续更新功能！

---

## 快速开始（Windows 便携版免装环境 · 源码版三步启动）

### 方式一：Windows 绿色免安装便携版（推荐新手，**请直接跳过下方 venv 与 pip 步骤**）

1. 前往 [**GitHub Releases 最新版本**](https://github.com/Axcxz1/hanpi-live-queue/releases/latest) 下载最新的 Windows 便携压缩包（文件名形如 `hanpi-live-queue-v*-win64.zip`，内置官方 Python 3.12 运行环境，由 [release.yml](.github/workflows/release.yml) 在每次打 `v*` 标签时通过测试、打包与离线 E2E 后自动构建发布，附带 `.sha256` 校验文件）。
2. 解压到非系统盘目录（如 `D:\live-queue\`，勿放在 `Program Files` 或网盘同步盘内）。
3. 双击 **`启动憨批排队机.vbs`**（无黑框，自动以独立应用窗口打开控制台）。
4. 首次启动会自动弹出 **「接入向导」**：可选 **B 站官方开放平台**、**B 站账号扫码直连** 或 **离线体验模式**——无需提前编辑 JSON 或重启，点保存即自动落盘配置并热切换连接，离线模式下也可先用底部模拟器调试好 OBS 皮肤再开播。

> 下播时可双击 **`停止憨批排队机.vbs`** 或点击控制台顶部 **「关闭排队机」** 优雅停机；用户向傻瓜指南详见同目录 [使用说明.txt](使用说明.txt)。

### 方式二：源码运行（Windows / macOS / Linux，需 Python 3.10+）

> **使用上面绿色便携包的用户请跳过本节！** 本项目不依赖 Node.js、外网 CDN 或前端构建步骤。

```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# macOS / Linux:      source .venv/bin/activate
python -m pip install -r requirements.txt
python app.py
```

默认监听 `127.0.0.1:8000`；打开终端提示的管理地址即可进入控制台与向导。如需跨设备或 Docker 容器长期托管，见下方 [固定配置](#固定配置与令牌说明) 与 [Docker 运行](#docker-部署)。

---

## 数据流与核心架构

```mermaid
flowchart LR
    Src["B站开放平台 / 网页直连 / 本地模拟"] --> Norm["adapters/ 协议归一化"]
    Norm --> Core["QueueCore (asyncio.Lock + SQLite WAL)"]
    AdminAct["控制台操作 / 授权房管弹幕"] --> Core
    Core --> Seq["单调快照 (revision, live_seq)"]
    Seq --> WS["WebSocket / HTTP 快照推送"]
    WS --> Panel["主播控制台 admin.html"]
    WS --> Overlay["OBS 展示页 overlay.html / 防白屏 overlay-boot.html"]
```

- **解耦适配器层**（[adapters/base.py](adapters/base.py)、[adapters/bilibili.py](adapters/bilibili.py)、[adapters/bilibili_web.py](adapters/bilibili_web.py)、[adapters/mock.py](adapters/mock.py)）：统一屏蔽官方开放平台 `LIVE_OPEN_PLATFORM_*` 与网页端 `DANMU_MSG / SEND_GIFT / SEND_GIFT_V2(Protobuf) / GUARD_BUY / SUPER_CHAT_MESSAGE` 差异；HTTP 与 WebSocket 长连接统一禁用系统/加速器代理（`ws_connect_kwargs()` 在 `websockets 12–15` 下自动传入 `proxy=None`）。
- **单进程事务核心**（[queue_core.py](queue_core.py)、[schema.sql](schema.sql)）：`asyncio.Lock` + SQLite `WAL` + `synchronous=FULL` 短同步事务，网络 IO 严格在锁外；事件去重、`undo_action` 与规则更新全量同事务提交，并带进程文件锁防双开。
- **双状态指示与时序防倒灌**：控制台顶栏独立显示 **「控制台本地连接」** 与 **「B 站接入状态灯」**（收到 `op=8 && code=0` 鉴权回包才亮绿灯，热切换带 `adapter_generation` 隔离）；网页直连未登录 `SESSDATA` / `uid=0` 打码或礼物协议漂移时在绿灯旁独立亮起黄色健康徽章；前端 [static/common.js](static/common.js) 按 `(revision, live_seq)` 单调覆盖，防止迟到的 HTTP 轮询冲掉更晚的 WS 状态。

---

## OBS / B 站直播姬配置指南

| 配置项 / 功能 | 说明与建议值 |
| --- | --- |
| **防白屏链接（推荐）** | 控制台点击 **「复制防白屏本地链接（先开直播姬用）」**，生成 `file:///.../overlay-boot.html?...`；即使先开直播姬/OBS 再开排队机，也能在后台自动探测并在启动后秒速加载 |
| **常规网页链接** | 点击 **「复制常规网页链接」**（`http://127.0.0.1:8000/overlay?...`），适用于跨电脑局域网 OBS 或反代场景；**首次配置需先保存写入 `config.json` 持久化令牌后方可复制，防重启后 401** |
| **源尺寸与透明** | 建议宽 `720`、高 `1080`、帧率 `30`；展示页自带透明背景，**无需绿幕抠像**，请取消勾选 OBS「不可见时关闭源」 |
| **4 套主题皮肤** | **星梦冰蓝** / **雪白毛玻璃** / **暗夜赛博** / **暖金电竞**，可在后台「OBS 展示布局与皮肤」实时热切换 |
| **3 套边框预设** | 一键应用 **紧凑窄框** / **标准竖栏** / **宽屏大字**，并联动同步整体与顶部公告字号 |
| **黄金比例缩放与微调** | 拖动主滑块按比例联动全界面字号；展开高级区可单独微调 ID、身份徽章、统计栏与公告字号（`12–60 px`）、不透明度（`30%–100%`） |
| **滚动与显隐定制** | 服务位固定置顶，主等待区与保留区分别限高往返滚动；顶部排队说明默认 `auto` 智能判断是否滚动（也可手动设为始终/关闭），并支持在后台自由开关顶部统计栏、观众头衔标签（关闭后自动左移补位）与 `备注：` 固定前缀 |
| **实时预览** | 点击控制台顶部 **「OBS 实时预览」** 可直接在页内切换 `380px / 540px / 720px` 宽度预览（即使尚未落盘固定令牌，本机实时预览也可直接试用） |

---

## 主要规则、弹幕控队与更新日志

完整 18+ 条业务规则与操作细节已整理至 [**docs/rules.md**](docs/rules.md)，重点能力包括：

- **观众自助与分级**：`排队` / `排队 游戏ID` / `取消排队` / `退队`；支持大航海优先或礼物插队优先、粉丝团/灯牌等级门槛、SC 累计、盲盒原价/开出价双口径、手动大航海有效期（舰长 30 天 / 提督 180 天 / 总督永久）及禁止普通观众保留开关。
- **房管与白名单弹幕控队**：开启后房管、主播本人及白名单 UID 可直接发弹幕执行 `下一位`、`过号`、`恢复`、`置顶`、`踢出`、`暂停排队`、`恢复排队`；**授权弹幕改变队列后同样支持「一键撤销」回退**，失败场景（空服务位/重名/不存在/规则禁止）实时向后台推送红色错误提示且不破坏已有撤销记录。
- **拖拽调序、设名次与取消置顶**：等待主队列支持按住手柄/空白处拖拽卡片或直接指定等待第几位（可跨越大航海及恢复优先锁定前列），并随时可单行点「取消固定 / 取消置顶」或顶部一键「取消全部固定」放回自然优先级排序，全程接入一键撤销。
- **版本更新记录**：所有从 `v1.0.0` 起的新功能与修复详见 [**CHANGELOG.md**](CHANGELOG.md)。

---

## 固定配置与令牌说明

如不使用首次接入向导，或需要在 headless / Docker 环境固定配置，可复制模板后编辑：

```bash
python -c "import shutil; shutil.copyfile('config.example.json', 'config.json')"
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

- **关于临时令牌与固定令牌**：`config.example.json` 里的 `CHANGE_ME` / `CHANGE_ME_TOO` 只是占位符；**保留占位符或缺少配置时，每次启动都会重新随机生成临时令牌，重启后旧 OBS 链接会失效（401）——正式开播必须通过“接入向导”点保存或手写随机字符串进 `config.json` 固定下来。** 管理台已阻止在 `overlay_token` 未落盘持久化时复制 OBS 链接。

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `host` / `port` | `127.0.0.1` / `8000` | 监听地址与端口（容器或局域网访问请设为 `0.0.0.0` 并务必固定强令牌） |
| `database_path` | `queue.db` | SQLite 路径，相对路径以配置文件所在目录为准 |
| `adapter` | `mock` | `mock`（离线模拟）、`bilibili`（官方开放平台，推荐）或 `bilibili_web`（免审扫码直连备选） |
| `min_gift_price` / `max_note_length` | `5.0` / `15` | 礼物门槛（元，最多 3 位小数）/ 备注最大长度 |
| `show_hold_queue_on_overlay` / `overlay_main_limit` | `true` / `12` | 旧库首启默认展示开关与可见人数（以后在后台实时调节并存库） |
| `idle_shutdown_seconds` | `0` | 空闲自动停机秒数；OBS 默认“不可见关闭源”，保持 `0` 可防直播中切场景误退出 |
| `admin_token` / `overlay_token` | 占位符 | 管理读写令牌 / 展示只读令牌（固定值至少 16 字符） |
| `public_base_url` | 空 | 反向代理或局域网访问根地址（如 `https://queue.example.com`，不支持路径前缀） |

---

## 安全提醒与责任边界

> [!CAUTION]
> **高危防泄密提醒（提 Issue / 求助前必看）**：
> - **切勿在公开仓库、Issue 或评论区粘贴或上传 `config.json`**，也**不要截屏/粘贴管理台或 OBS 完整 URL 中的 `token=` 参数**！
> - `config.json` 保存了控制令牌及扫码模式下的 `SESSDATA`（**泄露 `SESSDATA` 等于他人可能盗用你的 B 站账号**）。
> - 如不慎将凭据贴出，请**立即修改 B 站密码并在账号安全中心下线所有登录设备**，并重随 `admin_token` / `overlay_token`；GitHub 历史记录可能存在缓存，**作者无法替你清除已公开的凭据**。
> - 排查报错请用 UTF-8 打开并脱敏粘贴 `live-queue.log`。安全漏洞请按 [SECURITY.md](SECURITY.md) 私下报告。

- **协议与数据边界声明**：没有真实平台凭据时，仅验证本地解析逻辑，不得宣称真实房间已联通；缺失可靠金额、`open_id` 或 `msg_id` 时不猜测价格或伪造事件 ID；本工具不处理平台退款或对账，也无法补回平台未下发的消息；网页直连 (`bilibili_web`) 依赖 B 站私有协议，长期正式开播强烈建议前往 [B 站直播开放平台](https://open-live.bilibili.com/) 申请使用 `bilibili` 模式。

---

## Docker 部署与自动化测试

### Docker 部署

```bash
docker build -t hanpi-live-queue .
mkdir -p data
# 容器内默认监听 127.0.0.1（仅限回环），首次启动前必须在 data/config.json 预先填入 "host": "0.0.0.0" 与固定强令牌，否则宿主机和局域网均无法访问
docker run -d --name live-queue -p 8000:8000 -v "$(pwd)/data:/data" hanpi-live-queue
```

### 运行全量测试与抗摧残自检

仓库提供完整单元测试、前端 JS 回归以及全程使用内存库（不读写直播库、不监听端口、**可在直播中安全运行**）的异常注入与千人压测自检（当前基线包含 `405` 项 Pytest 用例〔含参数化展开〕、`13` 项内存库高并发与异常注入自检〔`--quick` 跳过千人压测、跑其余 12 项快速核验〕以及前端滚动/快照时序回归；[CI](.github/workflows/ci.yml) 在 Python `3.10 / 3.11 / 3.12` 下持续验证）：

```bash
python -m pip install -r requirements-dev.txt
python -m pytest tests -q                # 全部 Python 单元测试与并发/回归套件
python tests/test_hostile.py --quick     # 约 2 秒快速抗摧残自检（加全量千人压测去掉 --quick）
node tests/test_overlay_scroll.cjs       # 展示页滚动降级与边缘渐隐回归（可选，需 Node.js）
node tests/test_common_js.cjs            # 快照 (revision, live_seq) 防旧覆盖与备用同步回归
```

Windows 用户也可直接双击根目录 `自检.bat` 一键执行自检与 Pytest。

---

## 文件结构

```text
app.py                          FastAPI 服务、WS 广播、接入向导、热切换与更新接口
queue_core.py                   线程/协程锁定队列状态机与 SQLite 事务核心
schema.sql                      SQLite 表结构、唯一约束与触发器
update_checker.py               后台只读版本检查与跳版/关闭偏好管理
version.py                      应用版本号与发布链接单一事实源
adapters/
  base.py                       统一事件模型、弹幕指令解析与 WS 代理兼容辅助
  bilibili.py                   B 站官方开放平台适配器
  bilibili_web.py               B 站免审网页直连 / 二维码扫码适配器
  mock.py                       离线体验与模拟器适配器
static/
  admin.html                    主播控制台（Vue 3 无构建单文件）
  overlay.html                  OBS 透明展示页（四套主题与自适应滚动）
  overlay-boot.html             先开直播姬防白屏本地引导页
  common.js                     WS/HTTP 断线降级与单调快照协调器
  vue.global.prod.js            内置离线 Vue 3 运行时
  author-avatar.jpg             控制台与标签页内置头像
docs/
  rules.md                      18+ 项详细排队规则、弹幕控队与并发机制
  images/                       控制台与 OBS 四套皮肤效果截图
tests/
  test_concurrency.py           并发队列、撤销事务、房管弹幕、防白屏与持久化测试
  test_bilibili_adapter.py      开放平台协议、签名、心跳与重连状态测试
  test_bilibili_web_adapter.py  网页协议、WBI、Protobuf 盲盒、扫码与风控测试
  test_regressions.py           多口径排序、门槛升降与数据库迁移测试
  test_update_checker.py        版本检查、跳过版本、关闭开关与接口鉴权测试
  test_hostile.py               内存库异常注入与千人性能自检脚本
  test_overlay_scroll.cjs       展示页自动滚动前端 JS 回归
  test_common_js.cjs            common.js 单调快照防倒灌前端回归
.github/workflows/
  ci.yml                        每次推送/PR 自动运行全量 Python/JS 测试与抗摧残自检
  release.yml                   推送 v* 标签时自动跑测试、构建 Win64 便携包、E2E 验收、算 SHA256 并发布 Release
scripts/
  build_portable.py             Windows x64 便携包与 .sha256 可复现构建脚本
  verify_portable.py            便携包全流程离线启动、配置持久化、重启鉴权与模拟入队 E2E 验收脚本
Dockerfile / .dockerignore      容器化构建配置
CHANGELOG.md                    版本更新日志
SECURITY.md                     安全披露与排查边界说明
启动憨批排队机.vbs / 停止憨批排队机.vbs / 自检.bat
config.example.json / requirements.txt / requirements-dev.txt
使用说明.txt                    便携包内面向主播的傻瓜式图文前导说明
```

## License

本项目采用 [MIT License](LICENSE) 开源。欢迎提 Issue 与 PR（提交前请务必确认已清理个人 `config.json`、`queue.db` 与带令牌日志）。
