### 本次更新内容（v1.19.36-2-txyh）

- **修复 ProxyIPPool 本地关连误伤冷却问题**：在握手失败判定（`shouldPenalizeHandshakeError`）与 TCP 竞速拨号失败判定（`shouldPenalizeDialError`）中排除 `net.ErrClosed`（`use of closed network connection`）与 `io.ErrClosedPipe`，避免本地主动关闭连接（含 AnyTLS 建 session、切节点/关闭连接等场景）将正常代理 IP 误记为 `hs_fail=1` 并拉入 30 秒冷却，同时保持对真实远端超时、RST/EOF 及 REALITY 握手失败的冷却保护。
