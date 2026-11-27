# vendor 组件改动与绕开评估

对比基准：crates.io registry 同版本源码 `0.5.97`。

## saorsa-gossip-transport

文件：`src/udp_transport_adapter.rs`

新增 3 个可选配置字段及 builder：

- `mdns_enabled: Option<bool>`
- `mdns_namespace: Option<String>`
- `port_mapping_enabled: Option<bool>`

在构造 ant-quic `NodeConfig` 时透传：

```rust
node_config_builder = node_config_builder
    .mdns_enabled(enabled)
    .mdns_namespace(namespace)
    .port_mapping_enabled(enabled);
```

用途：

- 每个逻辑房间使用独立 mDNS namespace，避免同局域网多房间互相发现。
- 允许关闭/开启 UPnP IGD 端口映射。

能否绕开：

- 不能在当前上游 `saorsa-gossip-transport 0.5.97` 上保留同等能力。上游 `UdpTransportAdapterConfig` 没有这些字段，也无法从外部修改其内部 `NodeConfigBuilder`。
- 若绕开：删除 `runtime.rs` 中三个 `.with_*` 调用，接受 ant-quic 默认 mDNS/UPnP。代价是多房间 mDNS 隔离消失，UPnP 不可控。不建议。
- 正确长期方案：向 `saorsa-labs/saorsa-gossip` 提交这三个透传字段。

## saorsa-gossip-membership

文件：`src/lib.rs`

改动 1：`trait Membership` 增加默认方法：

```rust
async fn dispatch_message(&self, _sender: PeerId, _data: &[u8]) -> Result<()> {
    Ok(())
}
```

改动 2：`HyParViewMembership` 的 trait impl 转调同名固有方法：

```rust
async fn dispatch_message(&self, sender: PeerId, data: &[u8]) -> Result<()> {
    HyParViewMembership::dispatch_message(self, sender, data).await
}
```

用途：

- 上游 `HyParViewMembership` 已有固有 `dispatch_message`，但 `GossipRuntime.membership` 是 `Box<dyn Membership>`，无法调用固有方法。
- 运行时收到 `GossipStreamType::Membership` 帧时需要把 postcard 载荷交给 membership 状态机；没有 trait 方法就无法从 `dyn Membership` 调用。

能否绕开：

- 直接用上游会有两种选择：
  1. 不手工 dispatch，依赖运行时内部处理。但当前 `GossipRuntime` 没有把 Membership 流交给 membership 状态机的公开路径，实际会丢 SWIM/HyParView 消息。
  2. 放弃 `Box<dyn Membership>`，自己持有具体 `HyParViewMembership<UdpTransportAdapter>` 并绕开 `GossipRuntime` 的组装。这是大改，且与 pubsub/runtime 生命周期耦合。
- 结论：当前不能无行为损失地绕开；改动很小，适合向上游提交默认/转发实现。

## 结论

- 两个 vendor 补丁都只改一个文件，且是“上游已有能力未暴露”的胶水，不是自造协议。
- transport 补丁可以通过放弃 mDNS namespace/UPnP 控制来临时绕开，但不建议。
- membership 补丁没有等价的公开 API，无法低风险绕开。
- 建议保留 vendor，整理成两个上游 PR；合入后删除 `[patch.crates-io]`。

## 依赖升级结论（2026-11-24）

- 已升级 `saorsa-gossip` 0.5.95 -> 0.5.97；
- vendor 的 `saorsa-gossip-transport` / `saorsa-gossip-membership` 同步到 0.5.97，补丁保留；
- 0.5.96 -> 0.5.97 的源码无差异，仅版本/依赖元数据变化；
- `ant-quic` 仍为 `=0.29.0`：`saorsa-gossip` 0.5.97、`saorsa-gossip-transport` 0.5.97 都精确 pin `ant-quic = "=0.29.0"`。
- 尝试把根依赖升到 `ant-quic 0.30.0` 会出现两个 `ant_quic` 类型（0.29/0.30），`P2pEndpoint` 类型不匹配，编译失败。
- 结论：ant-quic 0.30 需等 saorsa 上游放宽 pin；自行 vendor 三个 saorsa crate 并改 pin 属于高风险改造。
