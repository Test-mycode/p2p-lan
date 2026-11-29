# vendor 改动与绕开评估（已删除）

- 日期：2026-11-29
- 状态：`vendor/` 已删除，根 `Cargo.toml` 不再有 `[patch.crates-io]`。

## 背景

0.7.2 升级时曾保留 `saorsa-gossip-transport` 的 mDNS/UPnP 透传 patch，用于：

- 每个房间独立 mDNS namespace；
- 关闭/开启 UPnP。

用户决定先删除 vendor，回到 crates.io 上游版本，并把局域网 mDNS 列为已知问题。

## 当前行为

上游 `saorsa-gossip-transport 0.7.2` 的 `UdpTransportAdapterConfig` 不暴露 mDNS/UPnP 配置，因此使用 ant-quic `NodeConfig` 默认值：

- `mdns_enabled = None` -> ant-quic 当前默认 **开启 mDNS，并自动连接**；
- `mdns_namespace = None` -> **没有 namespace 隔离**，同一局域网所有 ant-quic 服务都可能成为拨号候选；
- `port_mapping_enabled = None` -> ant-quic 当前默认 **开启 UPnP IGD 端口映射**。

## 影响

- 同一局域网内启动多个房间或多个实例时，transport 层可能自动互相发现并连接；房间控制面仍由 room topic 和 room key 隔离，但无法通过 mDNS namespace 做实例隔离。
- 无法从配置关闭 mDNS 或 UPnP。
- 这是当前已知问题，不是房间密钥/准入失效。

## 后续选项

1. 等上游 `saorsa-gossip-transport` 暴露 mDNS/UPnP 字段；
2. 重新引入最小 vendor patch；
3. 自行构造 ant-quic Node 并绕过 `UdpTransportAdapterConfig`（与 runtime 组装耦合，成本高）。

## 依赖版本

- `ant-quic = "0.32"`（实际解析 0.32.0）
- `saorsa-gossip = "0.7"`（实际解析 0.7.2）
- `saorsa-pqc = "0.5"`（实际解析 0.5.2）
- `saorsa-gossip 0.7.2` façade 自身仍精确 pin `ant-quic = "=0.32.0"`；彻底去掉需 fork/vendor façade。
