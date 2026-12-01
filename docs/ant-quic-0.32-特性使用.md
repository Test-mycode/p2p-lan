# ant-quic 0.32–0.34 新特性使用状态

- 日期：2026-11-30
- 目的：记录升级后哪些新能力已经接入，哪些受上游 transport API 限制暂不可用。

## 已接入

| 特性 | 状态 | 位置 |
|---|---|---|
| `P2pLinkConn` / `LinkConn` | 已使用 | `crates/core/src/registry.rs` 的 `ConnEntry` |
| `DatagramMuxV1`（RFC 9297 Context ID 1） | 已使用 | `LinkConn::send_datagram` / `recv_datagrams` |
| `InConnectionMigrationV1` | 默认开启，自动使用 | ant-quic 0.32+ 默认 |
| `PathMigrated` / `VirtualRouteDrained` 事件 | 已订阅并记录日志 | `registry.rs::spawn_path_events` |
| `GossipRuntime::start()` 单接收循环 | 已使用 | `crates/core/src/runtime.rs` |
| `BulkHandler` | 已使用 | `crates/core/src/node_auth.rs` |
| authenticated PubSub dispatch | 已使用 | saorsa runtime 0.7.4 |
| `MembershipEvent` API | 库已提供，当前未消费 | 需要状态 UI 时再接 |
| `CAP_PRIORITY_HINT_V1` | 库内部协商，应用无额外开关 | pubsub 内部 |
| relay header compression / ECN | 协议能力，取决于 relay 模式 | 当前未强制 Hybrid |

数据面关键变化：

```text
旧：Connection::send_datagram / read_datagram
新：P2pLinkConn::send_datagram / recv_datagrams
    -> DatagramMuxV1
    -> 应用 Context ID 1
    -> 可与 MASQUE relay 会话共存
```

发送、接收、keepalive、pending flush、升级后的旧连接关闭、路径迁移事件都走同一 `P2pLinkConn`。

## 受上游 API 限制，暂不可直接启用

当前 `saorsa-gossip-transport 0.7.4` 的 `UdpTransportAdapterConfig` 没有暴露以下 ant-quic 配置：

- `stateless_retry` / `StatelessRetryPolicy`
- `KeepAlivePolicy::PathAdaptive`
- `extra_bind_slots`
- ACK-v2 sender/receiver admission hooks
- `RelayForwardMode::Hybrid`
- relay service enable/disable
- 自定义 relay/bandwidth 参数
- 0.33 `standby_relay_failover` / `PathStandbyRelayV1`
- 0.33 `nat64_synthesis`
- 0.34 `relay_forward_mode` / `auto_migrate` NodeConfig 透传（transport 未暴露）

要启用这些，需要：

1. 上游 `saorsa-gossip-transport` 暴露透传字段；或
2. 重新引入 vendor patch；或
3. 不用 `UdpTransportAdapter`，自行构建 ant-quic `Node`（与 gossip runtime 组装耦合）。

当前选择：**不重新 vendor，不盲目打开未验证策略**。已接入的是当前 API 可达且对数据面直接有益的部分。

## 验证

- `cargo check --workspace` 通过；
- `cargo test -p p2p-lan` 33 个 lib 测试通过；
- 三节点部署（ant-quic 0.34 / gossip 0.7.4）：`s2`、`107`、`Fedora` 均 Online、members=3；
- `s2 -> 107` 5/5；
- `s2 -> Fedora` 5/5；
- `Fedora -> s2` 5/5；
- `Fedora -> 107` 重启后首轮 0/5，约 8s 后 5/5；
- 重启后的第一轮数据面曾短暂 0/5，随后恢复；属于连接替换/收敛窗口，不是持续故障。

## 注意

- `LinkConn` 要求接收端也使用同一 Context ID 语义；当前三节点都为新二进制。
- 如果回滚其中一个节点到旧二进制，数据面可能因裸 datagram 与 mux 不兼容而中断；回滚应整组进行。
- 路径迁移事件会更新成员 method 为 `Direct(migrated)`，但不会替代控制树的 parent/backup 选择。
