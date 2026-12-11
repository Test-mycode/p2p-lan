package com.p2plan

/**
 * Thin JNI surface for the Rust networking core. All methods are called from
 * the main thread; the Rust side owns its own core thread.
 */
object NativeBridge {
    init {
        System.loadLibrary("p2p_lan_android")
    }

    external fun setDataDir(path: String): String
    external fun start(configJson: String): String
    external fun stop(): String
    external fun status(): String
    external fun logs(): String
    external fun clearLogs()
    external fun connect(peer: String): String
    external fun disconnect(peer: String): String
    external fun attachTun(fd: Int, room: String, password: String): String
}
