### 本次更新内容（v1.19.36-4-txyh）

- **热重载保留已预热的 ProxyIPPool**：新增 `ProxyPoolResolver.PatchFrom`，在 `ApplyConfig`（更新订阅/热重载）时继承未过期的域名 IP 池、健康 RTT 与 `sampled`/`lastProbe` 状态（同时清零旧冷却计数），不再把已攒好的 `pool=8` 清零跌回 `pool=1`。
- **限制全池后台采样与探测并发，消除重载 DoH/TCP 风暴**：为 `ProxyPoolResolver` 增加全局并发信号量（`sampleSem=4` 限制全池并发 uncached DNS 采样、`probeSem=12` 限制全池并发主动 TCP 探测），避免更新订阅或冷启动瞬间同时发起 60+ DoH 查询与 70+ 并发探测拖垮测速导致批量 504。
- **消除热重载对新建 DNS 客户端的异步重置竞态**：`ApplyConfig` 中不再对刚新建的 `DefaultResolver`/`ProxyServerHostResolver` 异步触发 `ResetConnection()`，仅同步重置 `SystemResolver`。
