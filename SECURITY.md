# 安全政策（Security Policy）

## 发现安全漏洞请勿公开提 Issue

如果你在 **憨批排队机 / Live Queue** 中发现了任何安全隐患（例如令牌绕过、越权写入、凭据泄露风险等），**请勿在公开 Issue 或评论区直接披露细节或复现载荷**。

请通过以下私密方式反馈：
- 在 GitHub 仓库页面的 **Security → Advisories → Report a vulnerability** 提交私密安全报告（[创建私密报告](https://github.com/Axcxz1/hanpi-live-queue/security/advisories/new)）。

## 凭据保护与误泄密应急处置（重要）

本程序会在本地 `config.json` 中保存：
- `admin_token` / `overlay_token`（控制与只读访问令牌）
- B 站开放平台 `access_key_secret` / 主播 `identity_code`
- B 站扫码直连的 `SESSDATA`（等价于对应 B 站账号的登录凭据）

**请勿将 `config.json`、完整后台网址（含 `?token=...`）或未脱敏截图发给任何人或贴进公开 Issue。**

如果不慎已将 `config.json` 或 `SESSDATA` 贴到网上（即使立即删除，GitHub 编辑记录/搜索引擎仍可能缓存）：
1. **立即修改该 B 站账号密码**，并在 B 站账号安全中心点击**下线所有已登录设备**。
2. 若涉及官方开放平台密钥或身份码，请立即前往 B 站开放平台刷新/重置。
3. 使用命令重新生成随机 `admin_token` 与 `overlay_token` 替换 `config.json` 中旧令牌后重启排队机。
