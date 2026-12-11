# AGENTS.md

本文件是本仓库的工作约定。任何自动化代理、贡献者或协作者在修改代码前都必须先读。

## 0. 不可协商

- 用中文思考和写说明；**代码、命令、报错、日志保留原文**，不要翻译。
- **绝不提交密钥、令牌、密码、个人敏感信息**。
  - `.gitignore` 已忽略 `.ai/`、`docs/real_test.md`、`docs/转正与生产部署.md`、`deploy/*.env`、`deploy/*.exe`。
  - 不要为了让 diff 干净而移除这些忽略项。
  - 提交前执行敏感信息扫描；发现凭证先移除或改为占位符。
- **不主动 push**。只做本地提交；推送必须由用户明确要求。
- 不捏造：无证据时写「证据不足」，并给出复现/验证方式；不要用「应该可以」代替已验证结论。
- 大修改未获确认前不执行（见 §4）。
- 不要因为规则多而匆忙收尾、缩写推理或过早宣告完成。

## 1. 项目定位

`p2p-lan` 是基于 `ant-quic` + `tun-rs` 的点对点虚拟局域网：

- 每个节点同时 dial / accept，不区分固定 client/server；
- 房间号 + 密码加入，房间之间 topic/key 隔离；
- 每个房间一个虚拟 IPv4 subnet 和 TUN；
- 支持自动 IPAM 和固定 IP，不实现 DHCP；
- Windows / Linux，CLI + egui GUI；
- known peer 引导、mDNS 局域网发现、ant-quic NAT 穿透、控制树 relay 回退；
- 可选的节点准入密码（与房间密码独立）。

当前未实现：子网代理、端口转发、名称解析。相关设计见 `docs/子网代理_端口转发_名称访问_可行性.md`。

## 2. 架构不变量

修改数据面前先确认这些约束：

- **数据面不使用新增的 QUIC 应用流**。原始 IPv4 包走现有 QUIC datagram；TCP 的重传、排序、窗口由端到端 TCP 自己负责。
- 控制面沿用 saorsa-gossip 的 PubSub / membership / 现有控制流，不要为了数据面功能去改 gossip 的流协议。
- 每个 peer 只有一个共享 datagram reader（`crates/core/src/registry.rs`）；不要在房间层重复启动 reader。
- 房间数据面按目标虚拟 IP 查 roster；跨树回退走 `relay.rs` 的 `RelayPacket`。
- 房间控制消息必须用 room key 做 MAC/AEAD；新增广播字段必须进入 MAC，不能只靠序列化结构。
- 房间密码和节点密码是两套东西：房间密码保护房间状态，节点密码只做 transport 准入。
- 当前只支持 IPv4；新增 IPv6 属于大修改。
- 未来子网代理/虚拟路由的冲突处理必须 **fail closed**：重叠时不自动选赢家，不把流量送到错误目标。

## 3. 仓库结构

```text
crates/core/        核心库
  src/room_manager.rs    多房间生命周期、入站分发、relay
  src/room_dataplane.rs  TUN 读写、目标 peer、relay 回退
  src/room_pubsub.rs     房间加入、roster、heartbeat、控制树消息
  src/registry.rs        每 peer 唯一 datagram reader、懒连接
  src/protocol.rs        房间 key、AEAD、roster、IPAM、MAC
  src/node_auth.rs       节点密码准入
  src/tree.rs            控制树、parent/backup/failover
  src/netcfg.rs          Windows/Linux/Android 路由安装
  src/tun_win.rs         Wintun 后端（内嵌 DLL）
  src/tun_linux.rs       Linux TUN 后端
  src/tun_android.rs     Android VpnService TUN fd 后端
  assets/                内嵌 Wintun DLL 等静态资源
crates/cli/          CLI（二进制 p2p-lan）
crates/desktop/      egui 桌面 GUI
crates/android/      Android 原生 Compose 客户端（两阶段 VpnService + JNI）
docs/                设计、排障、部署文档
deploy/              systemd 示例；本地 env/exe 不提交
```

## 4. 变更流程

### 4.1 大修改先确认

「大修改」包括：公共接口/数据模型/安全逻辑、关键依赖/构建流程、跨模块重构/删除/迁移、可能影响线上行为或兼容性的改动。

执行前必须先给方案对比并请求确认；确认后走分支实验，通过再合并。方案对比至少包含：选项、适用场景、权衡、风险、证据、回滚方式。

### 4.2 变更记录

- 每条改动写到 **`.ai/YYYY-MM-DD-主题.md`**（平铺，不建子目录），至少包含：背景、改动、方案对比、影响范围、验证方式、回滚。
- 调研、根因分析、排障经验写 `docs/`，按主题命名。
- `.ai/` 和 `docs/` 按需读取，不默认全量加载。
- `.ai/` 已被 `.gitignore` 忽略；不要为了「完整」强行提交。

### 4.3 编辑原则

- 优先复用现有模式；不要为同一问题引入第二套约定。
- 改动导出符号前先查引用；不要留下旧别名/兼容 shim。
- 修根因，不要只压日志/吞错误/特殊处理某个输入。
- 改动行为后必须实跑证据：启动程序、看日志、ping/抓包/curl；不能只靠编译通过。
- 未获确认不要删除无关代码或改公共安全模型。

## 5. 环境与验证

### Windows

```bat
env.bat
cargo build --release --workspace
cargo test --workspace
```

- GUI 以管理员运行；Wintun DLL 已内嵌。
- 构建产物：`target/release/p2p-lan.exe`、`target/release/p2p-lan-gui.exe`。

### Linux

```bash
cargo build --release --workspace
cargo test --workspace
```

musl CLI：

```bash
cargo build --release --target x86_64-unknown-linux-musl -p p2p-lan-cli
```

- TUN 需要 `/dev/net/tun`、root 或 `CAP_NET_ADMIN`。
- 路由配置依赖 `ip` 命令。

### 验证规则

- 纯重构/改名/移动：跑项目定义的 `cargo test --workspace` 或 `cargo check --workspace` 即可。
- 行为改动：跑覆盖该行为的单个测试/最小实跑；必要时加三节点 smoke。
- 数据面改动至少验证：直连路径、强制 relay 路径、房间 source ACL、MTU/丢包边界。
- 报告里写清楚「跑了什么、结果是什么」；没跑就明确写没跑。

## 6. 提交与上传检查

提交前逐项确认：

- 没有密钥/密码/token/个人 IP 出现在新增 diff 中；
- `.ai/`、`docs/real_test.md`、`docs/转正与生产部署.md`、`deploy/*.env` 未被 `git add -f` 强行加入；
- `target/`、`crates/desktop/target/`、`deploy/*.exe` 未被提交；
- `README.md`、`AGENTS.md` 与实际行为一致；
- 变更记录已写，回滚方式明确；
- 用户没有要求 push 就不要 push。

## 7. 收尾重申

- **不提交密钥、不主动 push。**
- **大修改先确认。**
- **无证据不编造，验证靠实跑。**
- **冲突解决不了就问用户，不静默跳过。**
