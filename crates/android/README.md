# Android 客户端

Android 端已切换为 **原生 Kotlin + Jetpack Compose**，不再使用 egui/NativeActivity。Rust 核心仍复用 `crates/core`，通过 JNI 暴露启动、停止、状态、日志、成员连接操作和 TUN 附加。

## 启动流程

两阶段自动 IPAM：

1. Kotlin 调用 `NativeBridge.start(configJson)`；Rust 用 `RoomSpec::defer_tun = true` 加入房间，只启动控制面。
2. Compose 轮询 `NativeBridge.status()`，从 `assigned` 取得自动分配或固定的虚拟 IP。
3. 用该 IP、房间子网和 MTU 启动 `VpnService`，取得 detach 后的 TUN fd。
4. 调用 `NativeBridge.attachTun(fd, room, password)`，把 fd 交给已经运行的 core。
5. 核心附加成功后，状态里的 `tun_attached` 变为 true，数据面可用。

固定 IP 仍在“虚拟 IP”字段填写；留空表示自动 IPAM。

## 关键文件

- `src/lib.rs`：JNI 入口、core 生命周期、日志环形缓冲、`setDataDir`。
- `android/app/src/main/java/com/p2plan/MainActivity.kt`：原生 Compose 三 Tab（信息输入/在线列表/日志）、配置记忆、两阶段状态机。
- `android/app/src/main/java/com/p2plan/NativeBridge.kt`：Kotlin JNI 声明。
- `android/app/src/main/java/com/p2plan/P2pVpnService.kt`：建立 VpnService 并 detach TUN fd。
- `android/app/src/main/java/com/p2plan/VpnConsentActivity.kt`：请求 Android VPN 授权。

## 环境

需要 Android SDK、NDK、JDK 17 和 Gradle：

```bash
rustup target add aarch64-linux-android
export ANDROID_NDK_HOME=/path/to/android-ndk
export ANDROID_HOME=/path/to/android-sdk
```

本仓库当前使用 NDK `30.0.16248370`、compileSdk 35、minSdk 26。

## 构建 native 库

在仓库根目录：

```bat
set CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER=%ANDROID_NDK_HOME%\toolchains\llvm\prebuilt\windows-x86_64\bin\aarch64-linux-android26-clang.cmd
cargo build --manifest-path crates/android/Cargo.toml --target aarch64-linux-android
copy crates\android\target\aarch64-linux-android\debug\libp2p_lan_android.so crates\android\android\app\src\main\jniLibs\arm64-v8a\
```

Linux/macOS 对应把 linker 换成 `aarch64-linux-android26-clang`，复制命令用 `cp`。

Android crate 是独立 workspace，不会被根目录的 `cargo build --workspace` 编译。

## 构建 APK

```bash
cd crates/android/android
JAVA_HOME=/path/to/jdk-17 gradle assembleDebug
# APK: app/build/outputs/apk/debug/app-debug.apk
```

如果使用本机缓存的 Gradle 发行版，可直接运行对应 `gradle.bat`/`gradle`。`local.properties` 指向本机 Android SDK，不提交真实路径。

## 当前验证

- `cargo check --manifest-path crates/android/Cargo.toml` 通过。
- `cargo check --manifest-path crates/android/Cargo.toml --target aarch64-linux-android` 通过。
- Kotlin `compileDebugKotlin` 通过。
- `assembleDebug` 通过，APK 包含 `lib/arm64-v8a/libp2p_lan_android.so` 和 `com.p2plan.MainActivity`。
- 真机 M098FE 已安装并验证 UI、自动 IPAM、VpnService 和 TUN 附加。

### 临时 logcat

Android 核心日志默认只进内存环形缓冲，避免持续刷 logcat。需要排查时临时打开：

```bash
adb shell setprop debug.p2plan.logcat 1
adb shell am force-stop com.p2plan
adb shell am start -n com.p2plan/.MainActivity
adb logcat -s p2p-lan
```

排查完成后关闭并重启应用，避免日志量过大：

```bash
adb shell setprop debug.p2plan.logcat 0
adb shell am force-stop com.p2plan
```

## 当前限制

- 单 Activity、单房间、单 TUN；多房间需要多 VpnService/TUN 或 Android 侧多接口方案。
- 房间密码仍需满足策略：8–64 位、大小写、数字、特殊字符。
- VpnService 路由只覆盖房间子网；应用自身 QUIC UDP 不经过 TUN。
- 配置保存在应用私有 SharedPreferences；密码不写入日志。
- 监听端口默认 `0`（系统随机分配）；公网/固定入口节点应在桌面或 CLI 显式固定端口。
- VpnService 建立后如果核心附加 TUN 失败，错误会写入状态并显示在界面。
