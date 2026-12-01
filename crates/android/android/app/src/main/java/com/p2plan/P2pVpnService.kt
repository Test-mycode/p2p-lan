package com.p2plan

import android.app.Activity
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.net.VpnService
import android.os.Build
import android.os.ParcelFileDescriptor
import android.provider.Settings

/**
 * Sole owner of the Android TUN descriptor until it is detached for Rust.
 *
 * The Rust side polls [fd] through JNI. Only one interface/core is supported in
 * the fixed-IP Android MVP.
 */
class P2pVpnService : VpnService() {
    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        startForegroundNotification()
        val ip = intent?.getStringExtra(EXTRA_IP)
        val route = intent?.getStringExtra(EXTRA_ROUTE)
        val prefix = intent?.getIntExtra(EXTRA_PREFIX, 24) ?: 24
        val mtu = intent?.getIntExtra(EXTRA_MTU, 1100) ?: 1100
        if (ip.isNullOrBlank() || route.isNullOrBlank()) {
            fail(-3, "VpnService 缺少 IP/子网参数")
            stopSelf()
            return START_NOT_STICKY
        }
        if (fd >= 0) {
            fail(-3, "VpnService 已有活动 TUN")
            return START_NOT_STICKY
        }
        try {
            val builder = Builder()
                .setSession("p2plan")
                .addAddress(ip, 32)
                .addRoute(route, prefix)
                .setMtu(mtu)
                .setBlocking(true)
            val pfd: ParcelFileDescriptor = builder.establish()
                ?: run {
                    fail(-3, "VpnService.establish 返回空")
                    stopSelf()
                    return START_NOT_STICKY
                }
            fd = pfd.detachFd()
            lastError = null
        } catch (err: Exception) {
            fail(-3, "建立 VpnService 失败: ${err.message}")
            stopSelf()
        }
        return START_NOT_STICKY
    }

    override fun onRevoke() {
        fail(-3, "系统撤销了 VPN 权限")
        stopSelf()
    }

    override fun onDestroy() {
        // The Rust core owns the detached descriptor. If the system destroys
        // the service while it is still active, surface that so the native UI
        // can stop the core and close the descriptor.
        if (fd >= 0) {
            fail(-3, "VpnService 已停止")
        } else {
            fd = -1
        }
        super.onDestroy()
    }

    private fun startForegroundNotification() {
        val channelId = "p2plan-vpn"
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val manager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            manager.createNotificationChannel(
                NotificationChannel(channelId, "P2P LAN VPN", NotificationManager.IMPORTANCE_LOW)
            )
        }
        val launch = packageManager.getLaunchIntentForPackage(packageName)
            ?: Intent(this, android.app.NativeActivity::class.java)
        val pending = PendingIntent.getActivity(
            this,
            0,
            launch,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE,
        )
        val notification = Notification.Builder(this, channelId)
            .setContentTitle("P2P LAN")
            .setContentText("虚拟局域网正在运行")
            .setSmallIcon(android.R.drawable.stat_sys_warning)
            .setContentIntent(pending)
            .setOngoing(true)
            .build()
        startForeground(NOTIFICATION_ID, notification)
    }

    companion object {
        const val EXTRA_IP = "p2plan.ip"
        const val EXTRA_ROUTE = "p2plan.route"
        const val EXTRA_PREFIX = "p2plan.prefix"
        const val EXTRA_MTU = "p2plan.mtu"
        private const val NOTIFICATION_ID = 0x5042

        @Volatile
        private var fd: Int = -1

        @Volatile
        private var lastError: String? = null

        @JvmStatic
        fun startWithConsent(activity: Activity, ip: String, route: String, prefix: Int, mtu: Int) {
            fd = -1
            lastError = null
            val intent = Intent(activity, VpnConsentActivity::class.java)
                .putExtra(EXTRA_IP, ip)
                .putExtra(EXTRA_ROUTE, route)
                .putExtra(EXTRA_PREFIX, prefix)
                .putExtra(EXTRA_MTU, mtu)
            activity.startActivity(intent)
        }

        @JvmStatic
        fun deviceName(context: Context): String {
            val configured = Settings.Global.getString(
                context.contentResolver,
                Settings.Global.DEVICE_NAME,
            )
            return configured?.takeIf { it.isNotBlank() } ?: android.os.Build.MODEL
        }

        @JvmStatic
        fun pollFd(): Int = fd

        @JvmStatic
        fun lastError(): String? = lastError

        @JvmStatic
        fun stopVpn(activity: Activity) {
            activity.stopService(Intent(activity, P2pVpnService::class.java))
            fd = -1
        }

        @JvmStatic
        fun fail(code: Int, message: String) {
            lastError = message
            fd = code
        }
    }
}
