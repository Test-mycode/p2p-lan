package com.p2plan

import android.app.Activity
import android.content.Intent
import android.net.VpnService
import android.os.Bundle

/**
 * Requests the one-time Android VPN consent, then starts the VpnService.
 *
 * The native UI starts this activity through JNI and polls P2pVpnService.pollFd().
 */
class VpnConsentActivity : Activity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        val prepare = VpnService.prepare(this)
        if (prepare == null) {
            startVpn()
        } else {
            startActivityForResult(prepare, REQUEST_VPN)
        }
    }

    @Deprecated("Deprecated in Java")
    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        super.onActivityResult(requestCode, resultCode, data)
        if (requestCode == REQUEST_VPN && resultCode == RESULT_OK) {
            startVpn()
        } else {
            P2pVpnService.fail(-2, "VPN 授权被拒绝")
            finish()
        }
    }

    private fun startVpn() {
        val service = Intent(this, P2pVpnService::class.java)
        service.putExtra(P2pVpnService.EXTRA_IP, intent.getStringExtra(P2pVpnService.EXTRA_IP))
        service.putExtra(P2pVpnService.EXTRA_ROUTE, intent.getStringExtra(P2pVpnService.EXTRA_ROUTE))
        service.putExtra(P2pVpnService.EXTRA_PREFIX, intent.getIntExtra(P2pVpnService.EXTRA_PREFIX, 24))
        service.putExtra(P2pVpnService.EXTRA_MTU, intent.getIntExtra(P2pVpnService.EXTRA_MTU, 1100))
        startForegroundService(service)
        finish()
    }

    companion object {
        private const val REQUEST_VPN = 0x5042
    }
}
