### 本次更新内容（v1.19.36-3-txyh）

- **修复订阅更新热重载导致测速连接批量误冷却**：
  - `ApplyConfig` 热重载时改为先关闭旧 `ProxyPoolResolver` 与旧 `providers`（立即取消旧健康检查/测速），再创建并安装新的 DNS 与 `ProxyPoolResolver`，避免旧测速任务在重载窗口内继续拨号污染新 IP 池。
  - 为 `ProxyPoolResolver` 增加 `Closed()` 防护，`ReportProxyHandshakeResult` 及所有 `Record*` 回调在池关闭后直接忽略，不再将重载中断的在途连接计为 `hs_fail` / 冷却或触发冗余重试。
  - 将 `resolver.ResetConnection()` 提前至 `loadProvider` 启动新一轮健康检查之前，避免刚启动的新测速被 DNS 连接重置打断。
