### 本次更新内容（v1.19.36-7-txyh）

- **测活引擎转向“连通性优先、宁慢勿误判”**：
  - 修复假 504（`getProxyDelay` 优先判断 `err == nil && delay > 0` 返回 200，再判断 `ctx.Err()` 返回 504）与假活（`URLTest` 在状态码不满足 `expected-status` 时严格判失败并同步更新外层 `alive=false`）。
  - `unified-delay` 二次 `HEAD` 改用独立受限子预算（剩余 `>=1000ms` 才发，超时上限 `min(remaining/2, 1500ms)`），不再耗尽外层 `ctx` 或拉高延迟。
  - `URLTest` 内置“判死前复核”：非取消错误且剩余预算充足时退避 `250ms` 自动复核一次（默认/Google 测速地址复核切用 `https://cp.cloudflare.com/generate_204`，自定义地址保持原 URL）。
  - 后台健康检查并发降至 `6`、默认超时放宽至 `8000ms`：加入 2 次连续失败滞后，并通过 `DialContext` 被动跟踪真实流量（排除测活自身），60s 内有健康真实流量时保护节点不被单次巡检误杀；调用方 `context.Canceled` 不再修改 `alive` 状态。
- **修复组测速共享超时与真实流量故障切换窗口**：
  - `/group/:name/delay` 改为逐节点独立超时（拒绝 `timeout <= 0`），并发上限由 `16` 降至 `8`，避免后排节点被共享死线饿死。
  - `GroupBase.onDialFailed` 忽略 `context.Canceled` 与本地关闭错误，失败聚合窗口放宽至 `max(30s, testTimeout)` 并在触发健康检查后清零计数；`Fallback.Set` 默认超时对齐为 `8000ms`。
  - `url-test` 策略组未显式配置 `tolerance` 时默认启用 `150ms` 防抖容差。
- **ProxyIPPool 温和错峰与握手验证优先**：
  - 默认 `RaceStaggerDelay` 由 `0` 调为 `200ms`（YAML 未指定时用默认值，显式 `race-stagger-delay: 0` 仍保留零错峰），`ProbeAttempts` 由 `3` 调为 `2`，定期重探间隔由 `2m` 拉长至 `5m`。
  - 新增 `lastHandshakeSuccess` 记录并在热重载 `PatchFrom` 中保留；Tier 0 排序优先选择近期通过真实 TLS/REALITY 握手的 IP，并对 RTT 按 `100ms` 分桶增强粘性。
- **并入此前审计修复**：
  - 加固 DoH 冷启动预热交接（`dns/doh.go`）并修正热重载 `PatchFrom` 时清理 100% 探测丢包标记与精简池辅助逻辑。
