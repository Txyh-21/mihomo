### 本次更新内容（v1.19.36-5-txyh）

- **DoH 冷启动 HTTP/2 连接预热合并**：为 `dnsOverHTTPS` 新增 `dohClientEntry` 预热闸门，首个 HTTPS 请求建立连接期间并发查询等待并复用同一条 HTTP/2（或 HTTP/3）连接，消除热重载/冷启动瞬间 18ms 内并发打开 60+ 条 TCP+TLS 连接的尖峰；`Close()`/`ResetConnection()` 会及时唤醒等待者。
- **防护 DoH 客户端并发重复重建**：`resetClient` 增加失败实例校验（仅当 `doh.client == failed` 时才关闭并重建），避免同一旧连接上的并发错误反复销毁刚重建的新客户端。
- **`ProxyIPPool` 预热快路径与同域名查找 `singleflight` 合并**：
  - `lookupWithFamily` 在域名已有健康未过期且已采样（或通过 `PatchFrom` 继承）的 IP 池时直接返回结果，前台零 DoH 阻塞，仅在到期时异步触发单次后台重采样。
  - 冷启动/全部不健康回退路径按 `(domain, family)` 使用 `common/singleflight` 合并并发 `base` 查询，同域名多端口（如 `1mm:10001/10006/10007/...`）共享单次域名级解析，同时有意保留端口级失败/冷却状态隔离以免不同出口端口互相误伤。
