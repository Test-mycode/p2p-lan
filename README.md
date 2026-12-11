# p2p-lan

基于 [ant-quic](https://github.com/saorsa-labs/ant-quic) 和 [tun-rs](https://github.com/tun-rs/tun-rs) 的点对点虚拟局域网。

每个节点既是 client 也是 server：通过已知节点加入，使用房间号和密码建立加密房间，自动或固定分配虚拟 IPv4，并通过 TUN 提供三层网络。支持 Windows / Linux，提供 CLI、egui 桌面 GUI 和原生 Compose Android 客户端。

> 项目仍处于早期阶段。当前只实现 IPv4 房间 overlay；子网代理、端口转发、名称解析仍在设计阶段，详见 [docs/子网代理_端口转发_名称访问_可行性.md](docs/子网代理_端口转发_名称访问_可行性.md)。

## 功能

- **房间隔离**：房间号和密码派生独立 topic/key；不同房间互相不可见。
- **节点双向连接**：节点同时 dial 和 accept，不区分固定 server/client。
- **自动 / 固定虚拟 IP**：加入房间时自动分配，也可指定固定 IP。
- **TUN 三层网络**：每个房间一个 TUN，房间内可直接 `ping` / TCP / UDP。
- **已知节点 bootstrap**：`--peer host:port` 可重复，支持域名和 IP。
- **局域网发现**：未填写 known peer 且监听 `0.0.0.0` 时使用 mDNS 发现同房间节点。
- **NAT 穿透与中继**：ant-quic Direct、HolePunch、MASQUE Relay 回退。
- **多房间**：运行时加入/移除额外房间，CLI 与 GUI 都支持。
- **节点准入**：可选的 `--node-password`，在房间 PubSub/roster 之前完成节点认证。
- **Windows 单文件**：Windows 版内嵌官方 Wintun DLL，首次运行时释放，无需额外安装。
- **状态可观测**：`--status-json` 输出房间、成员、连接方式、树结构；GUI 实时展示。
- **Web 管理后台**：CLI 可加 `--web-listen` 提供与桌面 GUI 类似的配置、启动/停止、成员操作、状态和实时日志页面，Bearer token 保护，默认建议只绑定 loopback。

## 架构

```mermaid
flowchart TB
    CLI[CLI / egui GUI / Web] --> Core[Core runtime]
    Core --> RM[RoomManager<br/>N rooms]
    RM --> PS[Room PubSub<br/>roster / IPAM]
    RM --> TREE[Control tree<br/>relay / failover]
    RM --> DP[Room dataplane]
    DP --> TUN[TUN<br/>Windows Wintun / Linux tun]
    Core --> REG[Connection registry<br/>one datagram reader per peer]
    REG --> AQ[ant-quic endpoint]
    AQ --> NET[UDP / NAT traversal / relay]
```

数据面使用 **ant-quic `LinkConn` 的 QUIC datagram 承载原始 IPv4 包**，走 `DatagramMuxV1`（RFC 9297 Context ID 1），不新增应用流；TCP 的重传、排序和窗口由端到端 TCP 自己完成。控制面使用 saorsa-gossip 的 PubSub、membership 和现有控制流。

### 安全模型

- 房间密码不会出现在网络报文里；通过 Argon2id 派生 room key。
- 房间控制消息使用 ChaCha20-Poly1305 AEAD，room id 作为 AAD。
- 节点身份是持久化的 ML-DSA key；`--node-password` 与房间密码相互独立。
- 房间密码只保护房间状态和数据面准入，不会让恶意节点变成可信节点；暴露 LAN/端口前必须另行配置 ACL。

## 快速开始

### 依赖

- Rust stable，edition 2024。
- Windows：管理员权限运行；Wintun 已内嵌，不需要手工安装。
- Linux：`/dev/net/tun`，root 或 `CAP_NET_ADMIN`；系统需要 `ip` 命令。

### 构建

```bash
cargo build --release --workspace
```

Windows 使用当前仓库的 MinGW 工具链时，可先运行：

```bat
env.bat
cargo build --release --workspace
```

Linux musl 单文件 CLI：

```bash
cargo build --release --target x86_64-unknown-linux-musl -p p2p-lan-cli
```

Android（原生 Compose + 两阶段自动 IPAM，需要 Android SDK/NDK）：见 `crates/android/README.md`。

### 启动 CLI

第一个节点（作为已知节点）：

```bash
sudo ./target/release/p2p-lan \
  --room demo \
  --password 'ChangeMe1!' \
  --name node-a \
  --listen 0.0.0.0:4010 \
  --tree-root \
  --status-json /tmp/p2p-lan-status.json
```

第二个节点（通过 known peer 加入）：

```bash
sudo ./target/release/p2p-lan \
  --room demo \
  --password 'ChangeMe1!' \
  --name node-b \
  --listen 0.0.0.0:4011 \
  --peer 192.0.2.10:4010
```

加入成功后，节点会获得 `10.42.0.0/24` 内的地址，可以直接：

```bash
ping 10.42.0.2
```

局域网内也可以不填 `--peer`，但要求监听地址是 `0.0.0.0`，并允许 mDNS 发现。

### 启动 GUI

```bash
./target/release/p2p-lan-gui
```

Windows 需要以管理员身份启动。GUI 配置保存在：

- Windows：`%APPDATA%\p2p-lan\gui.json`
- Linux：`$XDG_CONFIG_HOME/p2p-lan/gui.json` 或 `~/.config/p2p-lan/gui.json`

GUI 中填写房间、密码、known peer、子网、TUN 名称和自动/固定 IP；额外房间可以逐行编辑。

### CLI Web 管理后台

CLI 增加 `--web-listen` 后启动一个与桌面 GUI 类似的管理页面。只使用 Web 管理时，可以不填 `--room`/`--password`，直接在页面里配置并启动：

```bash
sudo ./target/release/p2p-lan \
  --web-listen 127.0.0.1:8787 \
  --web-token 'replace-with-token'
```

如果同时填写房间和密码，CLI 会先启动该节点；省略时 Web 页面以“未启动”状态等待配置。

```bash
sudo ./target/release/p2p-lan \
  --room demo \
  --password 'ChangeMe1!' \
  --peer 192.0.2.10:4010 \
  --web-listen 127.0.0.1:8787
```

启动时打印一次 Bearer token；页面首次打开需要填入。页面提供节点配置、启动/停止、成员连接/断开、状态和实时日志。默认只建议绑定 `127.0.0.1`，通过 SSH 隧道访问；如需绑定公网地址，请自行加 TLS/反向代理，因为内置服务只使用 HTTP。

```text
web admin: http://127.0.0.1:8787/ (Authorization: Bearer <token>)
```

Token 也可以通过 `--web-token` 显式指定。页面配置（房间、密码、known peer 等）保存在浏览器 `localStorage`，刷新页面后仍保留；Bearer token 只保存在 `sessionStorage`。含密码，仅建议在受信任的本机浏览器使用。

## 常用参数

| 参数 | 说明 |
|---|---|
| `--room` | 房间号；非 Web 模式必填，Web 模式可在页面填写 |
| `--password` | 房间密码；非 Web 模式必填，8–64 字符，含大小写/数字/特殊字符 |
| `--name` | 节点显示名，默认系统 hostname |
| `--ip` | 固定虚拟 IP；省略则自动分配 |
| `--subnet` | 房间虚拟子网，默认 `10.42.0.0/24` |
| `--tun-name` | TUN 接口名，默认 `P2PLAN` |
| `--listen` | 本地 UDP 监听地址，默认 `0.0.0.0:9000` |
| `--peer` | known peer `host:port`，可重复 |
| `--node-password` | 节点准入密码；对端启用认证时必填 |
| `--advertise` | 明确映射的公网 UDP 地址，支持 `host:port`；仅在确有端口映射时填写 |
| `--relay-node` | ant-quic relay/MASQUE 回退节点，可重复 |
| `--tree-root` | 作为该房间控制树 root / 打洞协调候选 |
| `--relay-only` | 只加入控制和 relay，不创建 TUN |
| `--max-conn` | 最大普通连接数，relay 连接不占额度 |
| `--gossip-secs` | roster/heartbeat 周期，默认 5 秒 |
| `--keepalive-secs` | 链路心跳周期，1–60 秒 |
| `--status-json` | 输出状态 JSON 路径 |
| `--rooms-file` | 多房间 JSON 文件；非空时覆盖单房间参数 |
| `--web-listen` | 启用 Web 管理后台，例如 `127.0.0.1:8787` |
| `--web-token` | Web 后台 Bearer token；省略时随机生成并打印 |

### 多房间 JSON

```json
[
  {
    "room": "demo-a",
    "password": "ChangeMe1!",
    "ip": null,
    "subnet": "10.42.0.0/24",
    "tun_name": "P2PLAN",
    "mtu": 1100,
    "tree_root": true,
    "max_tree_children": 8,
    "observer_parents": 1,
    "relay_only": false
  },
  {
    "room": "demo-b",
    "password": "ChangeMe2!",
    "ip": "10.43.0.10",
    "subnet": "10.43.0.0/24",
    "tun_name": "P2PLAN2",
    "mtu": 1100,
    "tree_root": false
  }
]
```

## 工作方式

1. 通过 known peer 建立 ant-quic 连接；没有 known peer 时可在局域网用 mDNS 发现。
2. NodeAuth 完成后，加入房间的 PubSub topic，交换加密的 JoinReq/JoinResp/roster/heartbeat。
3. 每个成员获得房间虚拟 IP；TUN 安装该房间 subnet 的路由。
4. 数据面按目标虚拟 IP 查 roster；无连接时由 ant-quic 走 Direct/HolePunch/MASQUE Relay。
5. 连接按需建立，空闲后回收；手动 keep 的节点保持长连接。

MTU 默认 1100，是为了给 IPv4/IPv6 和 MASQUE 外层留余量。只有在确认路径 MTU 后才建议调大。

## 目录

```text
crates/core/       核心库（TUN、房间、控制树、数据面）
crates/cli/        CLI（二进制 p2p-lan）
crates/desktop/    egui 桌面 GUI
crates/android/    Android 原生 Compose 客户端（两阶段 VpnService + JNI）
crates/core/assets 内嵌 Wintun DLL 等资源
docs/              设计、部署和排障文档
deploy/            systemd/服务示例（本地凭证文件不提交）
```

核心模块：

- `room_pubsub.rs`：房间加入、roster、heartbeat、控制树消息。
- `room_manager.rs`：多房间生命周期、入站 datagram 分发、relay。
- `room_dataplane.rs`：TUN 读写、目标 peer 选择、relay 回退。
- `registry.rs`：每 peer 唯一 LinkConn datagram reader、懒连接、keep/pending、路径迁移事件。
- `protocol.rs`：房间 key、AEAD、roster、IPAM、MAC。
- `node_auth.rs`：节点密码准入。
- `tree.rs`：控制树、parent/backup、故障切换。
- `netcfg.rs`：Windows/Linux 路由安装。

## 当前限制

- 仅 IPv4；没有 DHCP，使用自动 IPAM 或固定 IP。
- 已知问题：ant-quic 局域网 mDNS 默认开启，当前无法配置 namespace 或关闭；同一局域网的多个房间/实例可能自动建立 transport 连接。房间控制面仍由 topic/key 隔离，但多房间 mDNS 隔离不可用。UPnP 也默认开启且当前无法关闭。
- 子网代理、端口转发、`name.p2p` 名称解析尚未实现，只有设计文档。
- WAN coordinator 自动发现尚未实现；跨公网场景使用显式 known peer。
- 公网高丢包链路上 relay 性能有限；TCP 性能取决于端到端 TCP 重传。
- Windows 需要管理员；Linux 需要 root 或 `CAP_NET_ADMIN`。
- 房间密码会保存在 GUI 本地配置中；不要在共享机器上保存敏感房间。
- 仓库当前没有 LICENSE 文件；上传前请确认许可证。

## 文档

- [多房间、单端口与节点准入设计](docs/多房间单端口与节点准入设计.md)
- [子网代理、端口转发、名称访问可行性](docs/子网代理_端口转发_名称访问_可行性.md)
- [已知问题与后续处理](docs/已知问题与后续处理.md)
- [ant-quic 0.32 新特性使用状态](docs/ant-quic-0.32-特性使用.md)

## 安全提示

不要把测试环境凭证、生产部署 env、`.ai/` 变更记录或个人配置提交到公开仓库。仓库的 `.gitignore` 已忽略本地测试/部署凭证；提交前仍应执行一次敏感信息扫描。
