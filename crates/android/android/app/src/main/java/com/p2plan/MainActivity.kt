package com.p2plan

import android.app.Activity
import android.content.Context
import android.content.Intent
import android.content.SharedPreferences
import android.net.VpnService
import android.os.Build
import android.os.Bundle
import android.provider.Settings
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.RowScope
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Switch
import androidx.compose.material3.Tab
import androidx.compose.material3.TabRow
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.material3.TopAppBar
import androidx.compose.material3.TopAppBarDefaults
import androidx.compose.material3.darkColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import kotlinx.coroutines.delay
import org.json.JSONArray
import org.json.JSONObject

private const val PREFS = "p2p-lan-android"
private const val LOG_LIMIT = 1000

data class FormState(
    val nodeName: String = "",
    val room: String = "",
    val password: String = "",
    val known: String = "",
    val nodePassword: String = "",
    val advertise: String = "",
    val relayNodes: String = "",
    val treeRoot: Boolean = false,
    val keepaliveSecs: String = "5",
    val localIp: String = "",
    val subnet: String = "10.42.0.0/24",
    val mtu: String = "1100",
    val listenPort: String = "0",
)

data class MemberUi(
    val peer: String,
    val name: String,
    val ip: String,
    val addrs: List<String>,
    val connected: Boolean,
    val relayed: Boolean,
    val treeRouted: Boolean,
    val dialing: Boolean,
    val kept: Boolean,
    val method: String?,
)

data class StatusUi(
    val running: Boolean = false,
    val phase: String = "Idle",
    val assigned: String = "",
    val connections: Int = 0,
    val tunAttached: Boolean = false,
    val room: String = "",
    val members: List<MemberUi> = emptyList(),
    val lastError: String = "",
)

class MainActivity : ComponentActivity() {
    private lateinit var prefs: SharedPreferences
    private lateinit var initial: FormState

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        prefs = getSharedPreferences(PREFS, Context.MODE_PRIVATE)
        NativeBridge.setDataDir(filesDir.resolve("p2p-lan").absolutePath)
        initial = loadForm()
        setContent {
            P2pTheme {
                P2pApp(initial, prefs, this)
            }
        }
    }

    override fun onDestroy() {
        if (!isChangingConfigurations) {
            NativeBridge.stop()
            P2pVpnService.stopVpn(this)
        }
        super.onDestroy()
    }

    private fun loadForm(): FormState {
        val deviceName = Settings.Global.getString(contentResolver, Settings.Global.DEVICE_NAME)
            ?.takeIf { it.isNotBlank() }
            ?: Build.MODEL
        return FormState(
            nodeName = prefs.getString("nodeName", null)?.takeIf { it.isNotBlank() } ?: deviceName,
            room = prefs.getString("room", "") ?: "",
            password = prefs.getString("password", "") ?: "",
            known = prefs.getString("known", "") ?: "",
            nodePassword = prefs.getString("nodePassword", "") ?: "",
            advertise = prefs.getString("advertise", "") ?: "",
            relayNodes = prefs.getString("relayNodes", "") ?: "",
            treeRoot = prefs.getBoolean("treeRoot", false),
            keepaliveSecs = prefs.getString("keepaliveSecs", "5") ?: "5",
            localIp = prefs.getString("localIp", "") ?: "",
            subnet = prefs.getString("subnet", "10.42.0.0/24") ?: "10.42.0.0/24",
            mtu = prefs.getString("mtu", "1100") ?: "1100",
            listenPort = prefs.getString("listenPort", "0") ?: "0",
        )
    }
}

@Composable
private fun P2pTheme(content: @Composable () -> Unit) {
    MaterialTheme(
        colorScheme = darkColorScheme(),
        content = content,
    )
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
private fun P2pApp(initial: FormState, prefs: SharedPreferences, activity: Activity) {
    var form by remember { mutableStateOf(initial) }
    var status by remember { mutableStateOf(StatusUi()) }
    var logs by remember { mutableStateOf<List<String>>(emptyList()) }
    var tab by remember { mutableIntStateOf(0) }
    var vpnRequested by remember { mutableStateOf(false) }
    var attachSent by remember { mutableStateOf(false) }
    var error by remember { mutableStateOf<String?>(null) }
    var notice by remember { mutableStateOf("填写房间和密码；虚拟 IP 留空表示自动 IPAM。") }

    LaunchedEffect(form) {
        saveForm(prefs, form)
    }

    LaunchedEffect(Unit) {
        while (true) {
            status = runCatching { parseStatus(NativeBridge.status()) }
                .getOrElse { StatusUi(lastError = it.message ?: "读取状态失败") }
            val nextLogs = runCatching { parseLogs(NativeBridge.logs()) }.getOrDefault(emptyList())
            if (nextLogs != logs) {
                logs = nextLogs.takeLast(LOG_LIMIT)
            }
            delay(750)
        }
    }

    LaunchedEffect(status.running, status.assigned, status.tunAttached, vpnRequested) {
        if (!status.running || status.tunAttached || vpnRequested || status.assigned.isBlank()) {
            return@LaunchedEffect
        }
        val subnet = parseSubnet(form.subnet)
        if (subnet == null) {
            error = "子网格式应为 a.b.c.d/len: ${form.subnet}"
            return@LaunchedEffect
        }
        if (!ipInSubnet(status.assigned, subnet.first, subnet.second)) {
            error = "分配 IP ${status.assigned} 不在子网 ${form.subnet} 内"
            return@LaunchedEffect
        }
        vpnRequested = true
        error = null
        notice = "已分配 ${status.assigned}，等待 VPN 授权…"
        val prepare = VpnService.prepare(activity)
        if (prepare == null) {
            startVpnService(activity, status.assigned, subnet.first, subnet.second, form.mtu.toIntOrNull() ?: 1100)
        } else {
            P2pVpnService.startWithConsent(
                activity,
                status.assigned,
                subnet.first,
                subnet.second,
                form.mtu.toIntOrNull() ?: 1100,
            )
        }
    }

    LaunchedEffect(status.running, vpnRequested, attachSent, status.tunAttached) {
        if (!status.running || !vpnRequested || attachSent || status.tunAttached) {
            return@LaunchedEffect
        }
        while (true) {
            val fd = P2pVpnService.pollFd()
            if (fd >= 0) {
                val result = runCatching {
                    NativeBridge.attachTun(fd, form.room, form.password)
                }.getOrElse { it.message ?: "附加 TUN 失败" }
                if (result.isNotEmpty()) {
                    error = result
                    vpnRequested = false
                } else {
                    attachSent = true
                    notice = "已安装 TUN fd，等待核心附加…"
                }
                return@LaunchedEffect
            }
            if (fd == -2 || fd == -3) {
                error = P2pVpnService.lastError() ?: "VpnService 建立失败"
                vpnRequested = false
                NativeBridge.stop()
                P2pVpnService.stopVpn(activity)
                return@LaunchedEffect
            }
            delay(250)
        }
    }

    LaunchedEffect(status.tunAttached) {
        if (status.tunAttached) {
            notice = "TUN 已附加，数据面可用"
            attachSent = true
        }
    }

    fun startCore() {
        error = null
        val json = buildConfigJson(form)
        val result = runCatching { NativeBridge.start(json.toString()) }
            .getOrElse { it.message ?: "启动核心失败" }
        if (result.isNotEmpty()) {
            error = result
            return
        }
        vpnRequested = false
        attachSent = false
        notice = "控制面加入中，等待自动分配虚拟 IP…"
    }

    fun stopCore() {
        NativeBridge.stop()
        P2pVpnService.stopVpn(activity)
        vpnRequested = false
        attachSent = false
        notice = "已停止"
    }

    Scaffold(
        topBar = {
            TopAppBar(
                title = { Text("P2P LAN") },
                colors = TopAppBarDefaults.topAppBarColors(
                    containerColor = MaterialTheme.colorScheme.surfaceVariant,
                ),
            )
        },
        bottomBar = {
            TabRow(selectedTabIndex = tab) {
                listOf("信息输入", "在线列表", "日志").forEachIndexed { index, title ->
                    Tab(
                        selected = tab == index,
                        onClick = { tab = index },
                        text = { Text(title) },
                    )
                }
            }
        },
    ) { padding ->
        Column(
            modifier = Modifier
                .padding(padding)
                .fillMaxSize(),
        ) {
            StatusHeader(status)
            if (error != null) {
                Text(
                    text = error ?: "",
                    color = MaterialTheme.colorScheme.error,
                    modifier = Modifier.padding(horizontal = 14.dp, vertical = 6.dp),
                    fontSize = 13.sp,
                )
            }
            Box(modifier = Modifier.weight(1f)) {
                when (tab) {
                    0 -> InputTab(
                        form = form,
                        enabled = !status.running,
                        notice = notice,
                        onForm = { form = it },
                        onConnect = ::startCore,
                        onStop = ::stopCore,
                    )
                    1 -> OnlineTab(
                        status = status,
                        onConnect = { peer ->
                            val result = NativeBridge.connect(peer)
                            if (result.isNotEmpty()) error = result
                        },
                        onDisconnect = { peer ->
                            val result = NativeBridge.disconnect(peer)
                            if (result.isNotEmpty()) error = result
                        },
                    )
                    else -> LogsTab(
                        logs = logs,
                        onClear = {
                            NativeBridge.clearLogs()
                            logs = emptyList()
                        },
                    )
                }
            }
        }
    }
}

@Composable
private fun StatusHeader(status: StatusUi) {
    val phase = phaseLabel(status.phase)
    val color = when (status.phase) {
        "Online" -> Color(0xFF55D187)
        "Error" -> MaterialTheme.colorScheme.error
        else -> MaterialTheme.colorScheme.onSurfaceVariant
    }
    Card(
        modifier = Modifier
            .fillMaxWidth()
            .padding(horizontal = 12.dp, vertical = 8.dp),
        colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant),
    ) {
        Column(Modifier.padding(12.dp), verticalArrangement = Arrangement.spacedBy(3.dp)) {
            Row(verticalAlignment = Alignment.CenterVertically) {
                Text("状态: ", fontSize = 13.sp)
                Text(phase, color = color, fontSize = 13.sp)
                Spacer(Modifier.width(10.dp))
                Text("本机 IP: ${status.assigned.ifBlank { "-" }}", fontSize = 13.sp)
                Spacer(Modifier.width(10.dp))
                Text("连接数: ${status.connections}", fontSize = 13.sp)
            }
            Text(
                "房间: ${status.room.ifBlank { "-" }} · TUN: ${if (status.tunAttached) "已附加" else "未附加"}",
                fontSize = 12.sp,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
            if (status.lastError.isNotBlank()) {
                Text(status.lastError, color = MaterialTheme.colorScheme.error, fontSize = 12.sp)
            }
        }
    }
}

@Composable
private fun InputTab(
    form: FormState,
    enabled: Boolean,
    notice: String,
    onForm: (FormState) -> Unit,
    onConnect: () -> Unit,
    onStop: () -> Unit,
) {
    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(14.dp),
        verticalArrangement = Arrangement.spacedBy(8.dp),
    ) {
        Text("信息输入", style = MaterialTheme.typography.titleMedium)
        Text("先加入房间取得虚拟 IP，再建立 VpnService。", fontSize = 12.sp, color = MaterialTheme.colorScheme.onSurfaceVariant)

        OutlinedTextField(
            value = form.nodeName,
            onValueChange = { onForm(form.copy(nodeName = it)) },
            label = { Text("节点名") },
            enabled = enabled,
            singleLine = true,
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = form.room,
            onValueChange = { onForm(form.copy(room = it)) },
            label = { Text("房间号") },
            enabled = enabled,
            singleLine = true,
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = form.password,
            onValueChange = { onForm(form.copy(password = it)) },
            label = { Text("房间密码") },
            enabled = enabled,
            singleLine = true,
            visualTransformation = PasswordVisualTransformation(),
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = form.known,
            onValueChange = { onForm(form.copy(known = it)) },
            label = { Text("已知节点") },
            placeholder = { Text("host:port，每行一个或用逗号/空格分隔") },
            enabled = enabled,
            minLines = 2,
            maxLines = 4,
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = form.nodePassword,
            onValueChange = { onForm(form.copy(nodePassword = it)) },
            label = { Text("节点密码") },
            placeholder = { Text("公网节点要求准入时填写") },
            enabled = enabled,
            singleLine = true,
            visualTransformation = PasswordVisualTransformation(),
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = form.advertise,
            onValueChange = { onForm(form.copy(advertise = it)) },
            label = { Text("advertise") },
            placeholder = { Text("host:port；仅真实 UDP 端口转发时填写") },
            enabled = enabled,
            singleLine = true,
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = form.relayNodes,
            onValueChange = { onForm(form.copy(relayNodes = it)) },
            label = { Text("relay 节点") },
            placeholder = { Text("host:port，可选") },
            enabled = enabled,
            singleLine = true,
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = form.localIp,
            onValueChange = { onForm(form.copy(localIp = it)) },
            label = { Text("虚拟 IP（空=自动）") },
            enabled = enabled,
            singleLine = true,
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = form.subnet,
            onValueChange = { onForm(form.copy(subnet = it)) },
            label = { Text("子网") },
            enabled = enabled,
            singleLine = true,
            modifier = Modifier.fillMaxWidth(),
        )
        OutlinedTextField(
            value = form.listenPort,
            onValueChange = { onForm(form.copy(listenPort = it)) },
            label = { Text("监听端口（0=自动）") },
            placeholder = { Text("0 表示系统随机分配") },
            enabled = enabled,
            singleLine = true,
            keyboardOptions = androidx.compose.foundation.text.KeyboardOptions(keyboardType = KeyboardType.Number),
            modifier = Modifier.fillMaxWidth(),
        )
        Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
            OutlinedTextField(
                value = form.mtu,
                onValueChange = { onForm(form.copy(mtu = it)) },
                label = { Text("MTU") },
                enabled = enabled,
                singleLine = true,
                keyboardOptions = androidx.compose.foundation.text.KeyboardOptions(keyboardType = KeyboardType.Number),
                modifier = Modifier.weight(1f),
            )
            OutlinedTextField(
                value = form.keepaliveSecs,
                onValueChange = { onForm(form.copy(keepaliveSecs = it)) },
                label = { Text("心跳(秒)") },
                enabled = enabled,
                singleLine = true,
                keyboardOptions = androidx.compose.foundation.text.KeyboardOptions(keyboardType = KeyboardType.Number),
                modifier = Modifier.weight(1f),
            )
        }
        Row(verticalAlignment = Alignment.CenterVertically) {
            Switch(
                checked = form.treeRoot,
                onCheckedChange = { onForm(form.copy(treeRoot = it)) },
                enabled = enabled,
            )
            Spacer(Modifier.width(8.dp))
            Text("作为控制树 root / 打洞协调候选", fontSize = 13.sp)
        }

        Row(horizontalArrangement = Arrangement.spacedBy(10.dp)) {
            Button(onClick = onConnect, enabled = enabled) { Text("连接") }
            OutlinedButton(onClick = onStop, enabled = !enabled) { Text("停止") }
        }
        Text(notice, fontSize = 12.sp, color = MaterialTheme.colorScheme.onSurfaceVariant)
    }
}

@Composable
private fun OnlineTab(
    status: StatusUi,
    onConnect: (String) -> Unit,
    onDisconnect: (String) -> Unit,
) {
    if (!status.running) {
        Column(Modifier.padding(14.dp)) {
            Text("在线列表", style = MaterialTheme.typography.titleMedium)
            Text("核心未启动。请先在“信息输入”页连接。", fontSize = 13.sp)
        }
        return
    }
    Column(Modifier.fillMaxSize()) {
        Text(
            "成员 (${status.members.size})",
            style = MaterialTheme.typography.titleMedium,
            modifier = Modifier.padding(horizontal = 14.dp, vertical = 8.dp),
        )
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .background(MaterialTheme.colorScheme.surfaceVariant)
                .padding(horizontal = 8.dp, vertical = 6.dp),
        ) {
            HeaderCell("名称", 1.2f)
            HeaderCell("IP", 1f)
            HeaderCell("状态", 0.9f)
            HeaderCell("路径", 0.8f)
            HeaderCell("操作", 0.7f)
        }
        LazyColumn(Modifier.fillMaxSize()) {
            items(status.members, key = { it.peer }) { member ->
                val isSelf = status.assigned == member.ip
                Row(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 8.dp, vertical = 7.dp),
                    verticalAlignment = Alignment.CenterVertically,
                ) {
                    Column(Modifier.weight(1.2f)) {
                        Text(member.name.ifBlank { "-" }, maxLines = 1, overflow = TextOverflow.Ellipsis, fontSize = 13.sp)
                        Text(member.peer.take(16), fontSize = 10.sp, fontFamily = FontFamily.Monospace, color = MaterialTheme.colorScheme.onSurfaceVariant)
                    }
                    Text(member.ip.ifBlank { "-" }, modifier = Modifier.weight(1f), fontSize = 12.sp)
                    Text(memberState(member, isSelf), modifier = Modifier.weight(0.9f), fontSize = 12.sp)
                    Text(memberPath(member), modifier = Modifier.weight(0.8f), fontSize = 12.sp)
                    Box(Modifier.weight(0.7f), contentAlignment = Alignment.CenterStart) {
                        if (!isSelf) {
                            when {
                                member.kept -> TextButton(onClick = { onDisconnect(member.peer) }) { Text("断开", fontSize = 12.sp) }
                                member.connected -> TextButton(onClick = { onConnect(member.peer) }) { Text("保持", fontSize = 12.sp) }
                                member.dialing -> TextButton(onClick = {}, enabled = false) { Text("连接中", fontSize = 12.sp) }
                                else -> TextButton(onClick = { onConnect(member.peer) }) { Text("连接", fontSize = 12.sp) }
                            }
                        }
                    }
                }
                HorizontalDivider()
            }
        }
    }
}

@Composable
private fun RowScope.HeaderCell(text: String, weight: Float) {
    Text(text, modifier = Modifier.weight(weight), fontSize = 12.sp, color = MaterialTheme.colorScheme.onSurfaceVariant)
}

@Composable
private fun LogsTab(logs: List<String>, onClear: () -> Unit) {
    val listState = rememberLazyListState()
    LaunchedEffect(logs.size) {
        if (logs.isNotEmpty()) {
            listState.scrollToItem(logs.lastIndex)
        }
    }
    Column(Modifier.fillMaxSize()) {
        Row(
            modifier = Modifier
                .fillMaxWidth()
                .padding(horizontal = 14.dp, vertical = 8.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Text("日志", style = MaterialTheme.typography.titleMedium)
            Spacer(Modifier.weight(1f))
            Text("${logs.size} 行", fontSize = 12.sp, color = MaterialTheme.colorScheme.onSurfaceVariant)
            Spacer(Modifier.width(10.dp))
            TextButton(onClick = onClear) { Text("清空") }
        }
        Text(
            "包含核心 tracing 输出；仅保存在内存中。",
            fontSize = 12.sp,
            color = MaterialTheme.colorScheme.onSurfaceVariant,
            modifier = Modifier.padding(horizontal = 14.dp),
        )
        LazyColumn(
            state = listState,
            modifier = Modifier
                .fillMaxSize()
                .padding(horizontal = 10.dp, vertical = 8.dp),
        ) {
            items(logs) { line ->
                Text(line, fontFamily = FontFamily.Monospace, fontSize = 11.sp)
            }
        }
    }
}

private fun saveForm(prefs: SharedPreferences, form: FormState) {
    prefs.edit()
        .putString("nodeName", form.nodeName)
        .putString("room", form.room)
        .putString("password", form.password)
        .putString("known", form.known)
        .putString("nodePassword", form.nodePassword)
        .putString("advertise", form.advertise)
        .putString("relayNodes", form.relayNodes)
        .putBoolean("treeRoot", form.treeRoot)
        .putString("keepaliveSecs", form.keepaliveSecs)
        .putString("localIp", form.localIp)
        .putString("subnet", form.subnet)
        .putString("mtu", form.mtu)
        .putString("listenPort", form.listenPort)
        .apply()
}

private fun splitEndpoints(value: String): List<String> =
    value.split(',', ';', ' ', '\n', '\r', '\t')
        .map { it.trim() }
        .filter { it.isNotEmpty() }

private fun buildConfigJson(form: FormState): JSONObject = JSONObject().apply {
    put("room", form.room.trim())
    put("password", form.password)
    put("node_name", form.nodeName.trim())
    put("known", JSONArray(splitEndpoints(form.known)))
    put("node_password", form.nodePassword.trim().ifBlank { null } ?: JSONObject.NULL)
    put("advertise", form.advertise.trim().ifBlank { null } ?: JSONObject.NULL)
    put("relay_nodes", JSONArray(splitEndpoints(form.relayNodes)))
    put("tree_root", form.treeRoot)
    put("keepalive_secs", form.keepaliveSecs.toLongOrNull() ?: 5L)
    put("local_ip", form.localIp.trim().ifBlank { null } ?: JSONObject.NULL)
    put("subnet", form.subnet.trim())
    put("mtu", form.mtu.toIntOrNull() ?: 1100)
    put("listen_port", form.listenPort.toIntOrNull()?.coerceIn(0, 65535) ?: 0)
}

private fun parseStatus(raw: String): StatusUi {
    if (raw.isBlank()) return StatusUi()
    val obj = JSONObject(raw)
    val running = obj.optBoolean("running", false)
    if (!running) {
        return StatusUi(
            running = false,
            phase = "Stopped",
            lastError = optString(obj, "last_error"),
        )
    }
    val room = obj.optJSONArray("rooms")?.optJSONObject(0)
    val members = parseMembers(room?.optJSONArray("members") ?: obj.optJSONArray("members"))
    val assigned = optString(room, "assigned").ifBlank { optString(obj, "assigned") }
    val roomName = optString(room, "room")
    return StatusUi(
        running = true,
        phase = optString(obj, "phase").ifBlank { "Idle" },
        assigned = assigned,
        connections = obj.optInt("connections", 0),
        tunAttached = room?.optBoolean("tun_attached", false) ?: obj.optBoolean("tun_attached", false),
        room = roomName,
        members = members,
        lastError = optString(obj, "last_error"),
    )
}

private fun parseMembers(array: JSONArray?): List<MemberUi> {
    if (array == null) return emptyList()
    val result = ArrayList<MemberUi>(array.length())
    for (i in 0 until array.length()) {
        val o = array.optJSONObject(i) ?: continue
        val addrs = o.optJSONArray("addrs")?.let { a ->
            (0 until a.length()).mapNotNull { a.optString(it).takeIf { value -> value.isNotBlank() } }
        } ?: emptyList()
        result += MemberUi(
            peer = optString(o, "peer"),
            name = optString(o, "name"),
            ip = optString(o, "ip"),
            addrs = addrs,
            connected = o.optBoolean("connected", false),
            relayed = o.optBoolean("relayed", false),
            treeRouted = o.optBoolean("tree_routed", false),
            dialing = o.optBoolean("dialing", false),
            kept = o.optBoolean("kept", false),
            method = if (o.isNull("method")) null else o.optString("method").takeIf { it.isNotBlank() },
        )
    }
    return result
}

private fun parseLogs(raw: String): List<String> {
    if (raw.isBlank()) return emptyList()
    val array = JSONArray(raw)
    return (0 until array.length()).mapNotNull { array.optString(it).takeIf { line -> line.isNotBlank() } }
}

private fun optString(obj: JSONObject?, name: String): String =
    if (obj == null || obj.isNull(name)) "" else obj.optString(name, "")

private fun phaseLabel(phase: String): String = when (phase) {
    "Online" -> "在线"
    "Joining" -> "加入中"
    "Reconnecting" -> "重连中"
    "Stopped" -> "已停止"
    "Error" -> "错误"
    else -> "空闲"
}

private fun memberState(member: MemberUi, isSelf: Boolean): String = when {
    isSelf -> "self"
    member.kept && member.connected && member.relayed -> "中继保持"
    member.kept && member.connected -> "保持中"
    member.connected -> "临时连接"
    member.dialing -> "连接中"
    member.treeRouted -> "待建链"
    else -> "known"
}

private fun memberPath(member: MemberUi): String {
    val method = member.method
    if (!method.isNullOrBlank()) {
        val lower = method.lowercase()
        return when {
            lower.contains("relay") -> "中继"
            method.equals("inbound", ignoreCase = true) -> "入站"
            method.startsWith("Direct") -> "直连"
            lower.contains("holepunch") -> "打洞"
            else -> "其他"
        }
    }
    if (member.treeRouted) return "待建链"
    return "-"
}

private fun parseSubnet(value: String): Pair<String, Int>? {
    val parts = value.trim().split('/')
    if (parts.size != 2) return null
    val ip = parts[0].trim()
    val prefix = parts[1].trim().toIntOrNull() ?: return null
    if (prefix !in 0..32) return null
    val network = ipv4ToLong(ip) ?: return null
    val mask = if (prefix == 0) 0L else 0xFFFFFFFFL shl (32 - prefix)
    return longToIpv4(network and mask) to prefix
}

private fun ipInSubnet(ip: String, network: String, prefix: Int): Boolean {
    val value = ipv4ToLong(ip) ?: return false
    val net = ipv4ToLong(network) ?: return false
    val mask = if (prefix == 0) 0L else 0xFFFFFFFFL shl (32 - prefix)
    return (value and mask) == (net and mask)
}

private fun ipv4ToLong(value: String): Long? {
    val parts = value.trim().split('.')
    if (parts.size != 4) return null
    var result = 0L
    for (part in parts) {
        val n = part.toIntOrNull() ?: return null
        if (n !in 0..255) return null
        result = (result shl 8) or n.toLong()
    }
    return result
}

private fun longToIpv4(value: Long): String =
    "${(value ushr 24) and 0xFF}.${(value ushr 16) and 0xFF}.${(value ushr 8) and 0xFF}.${value and 0xFF}"

private fun startVpnService(activity: Activity, ip: String, route: String, prefix: Int, mtu: Int) {
    val service = Intent(activity, P2pVpnService::class.java)
    service.putExtra(P2pVpnService.EXTRA_IP, ip)
    service.putExtra(P2pVpnService.EXTRA_ROUTE, route)
    service.putExtra(P2pVpnService.EXTRA_PREFIX, prefix)
    service.putExtra(P2pVpnService.EXTRA_MTU, mtu)
    if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
        activity.startForegroundService(service)
    } else {
        activity.startService(service)
    }
}
