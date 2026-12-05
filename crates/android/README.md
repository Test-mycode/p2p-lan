# Android 客户端

当前实现是 **两阶段自动 IPAM**：

1. 核心先以 `RoomSpec::defer_tun = true` 加入房间；控制面完成 roster/树/自动 IP 分配，但不打开 TUN。
2. Rust 从 `Status` 读取分配到的虚拟 IP。
3. 用该 IP 和房间子网启动 `VpnService`，detach TUN fd。
4. `CoreHandle::attach_tun(room)` 把 fd 附加到已经运行的房间。

固定 IP 仍可用：在界面填写“虚拟 IP（空=自动）”。固定 IP 会替代自动分配，但仍走相同两阶段流程。

## 关键文件

- `src/ui.rs`：Android egui 三 Tab（信息输入/在线列表/日志）与两阶段状态机。
- `src/lib.rs`：应用内 tracing 日志环形缓冲。
- `src/lib.rs`：`start()` 启动控制面；`attach_tun()` 安装 fd 并附加 TUN。
- `src/platform.rs`：JNI 桥接；从 App ClassLoader 加载 Kotlin 类。
- `android/app/src/main/java/com/p2plan/P2pVpnService.kt`：建立 VPN 并 detach fd。
- `android/app/src/main/java/com/p2plan/VpnConsentActivity.kt`：请求 Android VPN 授权。

## 环境

需要 Android SDK、NDK、`cargo-ndk`：

```bash
rustup target add aarch64-linux-android
cargo install cargo-ndk
export ANDROID_NDK_HOME=/path/to/ndk
```

## 构建 native 库

```bash
cd crates/android/android
cargo ndk -t arm64-v8a -o app/src/main/jniLibs build --release -p p2p-lan-android
```

## 构建 APK

```bash
cd crates/android/android
gradle assembleDebug
# 或在 Android Studio 中打开 crates/android/android，使用 IDE 的 Gradle wrapper。
```

## 当前限制

- 本机已用 Android SDK/NDK 构建 debug APK，并在 Xiaomi M098FE 上验证自动 IPAM、VpnService fd 和 TUN 附加。
- 公网 `p2p-test` 已验证 Android ↔ srvS2、fedora；srv107 relay 已打通，但仍有约 20% 丢包和 200–500ms 延迟。
- 节点名默认取 Android 设备名；房间、密码、节点密码、已知节点、advertise、relay 节点、IP、子网、MTU、心跳保存在应用私有 `files/p2p-lan/android-ui.json`。
- 界面分为“信息输入”“在线列表”“日志”三个 Tab；在线列表显示状态/路径/Peer/地址，日志保留最近 1000 行。
- 公网节点启用节点准入时，必须在“节点密码”填写与 root 一致的密码，否则房间消息会被拒绝。
- 单房间、单 TUN；多房间需要多个 VpnService/TUN 或 Android 侧多接口方案。
- 已知节点建议填写，例如 `192.168.1.10:9000`，或可解析的 `host:port`。
- 房间密码仍需满足策略：8–64 位、大小写、数字、特殊字符。
- VpnService 路由只覆盖房间子网；应用自身 QUIC UDP 不经过 TUN。
- Android 的 VpnService 建立后，如果核心附加 TUN 失败，错误会写入 `Status.last_error`，界面显示并停止。
