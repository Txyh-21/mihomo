### 本次更新内容（v1.19.36-6-txyh）

- **区分“真挂”硬错误与“偶发抖动”**：
  - 新增 `isHardDialError` / `isHardHandshakeError` 与 `RecordDialFailureWithErr`（`component/dialer/proxy_race.go` 透传拨号错误）。
  - `connection refused` / `REALITY authentication failed` / 证书与协议错误等硬失败仍第 1 次即进入 `BaseCooldown`（30s）快速冷却。
  - `EOF`、`context deadline exceeded`、超时、`tls: first record does not look like a TLS handshake`、`connection reset` / `wsarecv` 等偶发抖动归为 Transient。
- **偶发错误改为二次失败阈值（首次仅降级 Tier 2，不锁 30s 冷却）**：
  - 首次非合并偶发失败只记录 `failCount`/`handshakeFailCount` 与失败时间并降级到 Tier 2 备份波次（多 IP 节点下一次请求立刻优先走其他健康 IP），不施加 30s 硬冷却；并发在途失败继续合并，不会把单次抖动顶成冷却。
  - 连续第 2 次非合并失败（或再遇硬错误）才进入 `30s → 60s → 120s` 退避冷却；单次偶发失败超过衰变窗口（`MaxCooldown`）后自动升回 Tier 1 观察。
  - 新增 `tcpHardFails` / `hsHardFails` 将硬冷却退避阶数与总失败数解耦，`buildProbeSummaryLocked` 在 `healthy=[...]` 中如实展示无冷却的降级 IP（如 `fail=1` / `hs_fail=1`）。
- **保底保留 1 个 / 全冷却立即解封保护**：
  - 新增 `ensureSurvivorLocked`：在 `RecordDialFailureWithErr`、`RecordHandshakeFailure` 与主动探测导致某 `(domain, port, scope)` 全部可用 IP 进入冷却时，立即清除**最不差 1 个 IP** 的硬冷却（保留失败计数使其留在 Tier 2），并由失败路径触发后台 DNS 重采样与全量重探，避免单 IP 节点（如 `aws-jpv1`、`us08`、`flaw-plus7`）及 `eb:4443` 长期锁死在 `healthy=[]`。
  - 主动探测完成路径中不反向触发 `startSampleLocked`，杜绝全死节点上的 `probeTarget ↔ sampleDomain` 无限循环。
