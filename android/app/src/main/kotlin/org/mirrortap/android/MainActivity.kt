package org.mirrortap.android

import android.Manifest
import android.annotation.SuppressLint
import android.content.Intent
import android.content.pm.PackageManager
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.provider.Settings
import android.webkit.WebResourceRequest
import android.webkit.WebSettings
import android.webkit.WebView
import android.webkit.WebViewClient
import androidx.activity.ComponentActivity
import androidx.activity.SystemBarStyle
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Switch
import androidx.compose.material3.Tab
import androidx.compose.material3.TabRow
import androidx.compose.material3.Text
import androidx.compose.material3.darkColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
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
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.compose.ui.viewinterop.AndroidView
import androidx.core.content.ContextCompat

class MainActivity : ComponentActivity() {
    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge(
            statusBarStyle = SystemBarStyle.dark(android.graphics.Color.TRANSPARENT),
            navigationBarStyle = SystemBarStyle.dark(android.graphics.Color.TRANSPARENT)
        )
        setContent {
            MaterialTheme(
                colorScheme = darkColorScheme(
                    primary = Color(0xFF38BDF8),
                    background = Color(0xFF0F1419),
                    surface = Color(0xFF171F27),
                )
            ) {
                MirrorTapApp()
            }
        }
    }
}

@Composable
private fun MirrorTapApp() {
    val context = LocalContext.current
    val state by ServiceStateStore.state.collectAsState()
    // Open directly on "Painel Local" (tab 0 = Entrada / Saída) so channels, webhook & Whisper are front and center.
    var selectedTab by remember { mutableIntStateOf(0) }
    var startOnBoot by remember { mutableStateOf(ServiceStateStore.isStartOnBootEnabled(context)) }
    var audioRelay by remember { mutableStateOf(ServiceStateStore.isAudioRelayEnabled(context)) }

    val notifLauncher = rememberLauncherForActivityResult(
        contract = ActivityResultContracts.RequestPermission()
    ) {
        MirrorTapService.start(context)
    }

    fun startGatewayWithPermission() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU &&
            ContextCompat.checkSelfPermission(context, Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            notifLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
        } else {
            MirrorTapService.start(context)
        }
    }

    // Auto-start local service on app launch so the Mini-UI is immediately available.
    LaunchedEffect(Unit) {
        if (!state.running) {
            startGatewayWithPermission()
        }
    }

    Scaffold(
        modifier = Modifier.fillMaxSize(),
        containerColor = Color(0xFF0F1419),
    ) { innerPadding ->
        Column(
            modifier = Modifier
                .fillMaxSize()
                .padding(innerPadding)
        ) {
            // Top bar
            Row(
                modifier = Modifier
                    .fillMaxWidth()
                    .background(Color(0xFF131A22))
                    .padding(horizontal = 16.dp, vertical = 12.dp),
                verticalAlignment = Alignment.CenterVertically,
                horizontalArrangement = Arrangement.SpaceBetween
            ) {
                Column {
                    Text(
                        text = "mirrortap",
                        fontSize = 18.sp,
                        fontWeight = FontWeight.Bold,
                        color = Color(0xFFE6EDF3)
                    )
                    Text(
                        text = "Read-Only Gateway • 127.0.0.1:8787",
                        fontSize = 12.sp,
                        color = Color(0xFF8B9BB0)
                    )
                }
                val badgeBg = when {
                    state.ready -> Color(0xFF132E1E)
                    state.running -> Color(0xFF33240D)
                    else -> Color(0xFF351518)
                }
                val badgeFg = when {
                    state.ready -> Color(0xFF22C55E)
                    state.running -> Color(0xFFF59E0B)
                    else -> Color(0xFFEF4444)
                }
                val badgeLabel = when {
                    state.ready -> "ATIVO"
                    state.running -> "INICIANDO"
                    else -> "PARADO"
                }
                Text(
                    text = badgeLabel,
                    fontSize = 11.sp,
                    fontWeight = FontWeight.Bold,
                    color = badgeFg,
                    modifier = Modifier
                        .background(badgeBg, RoundedCornerShape(999.dp))
                        .padding(horizontal = 10.dp, vertical = 4.dp)
                )
            }

            TabRow(
                selectedTabIndex = selectedTab,
                containerColor = Color(0xFF131A22),
                contentColor = Color(0xFF38BDF8)
            ) {
                Tab(
                    selected = selectedTab == 0,
                    onClick = { selectedTab = 0 },
                    text = { Text("Painel (Entrada / Saída)") }
                )
                Tab(
                    selected = selectedTab == 1,
                    onClick = { selectedTab = 1 },
                    text = { Text("Serviço & Logs") }
                )
            }

            if (selectedTab == 0) {
                LocalPanelWebView(
                    url = state.listenUrl,
                    ready = state.ready,
                    onExternalUrl = { uri ->
                        runCatching { context.startActivity(Intent(Intent.ACTION_VIEW, uri)) }
                    }
                )
            } else {
                ServiceControlTab(
                    state = state,
                    startOnBoot = startOnBoot,
                    audioRelay = audioRelay,
                    onStart = { startGatewayWithPermission() },
                    onStop = { MirrorTapService.stop(context) },
                    onOpenPanel = { selectedTab = 0 },
                    onToggleBoot = { checked ->
                        startOnBoot = checked
                        ServiceStateStore.setStartOnBootEnabled(context, checked)
                    },
                    onToggleAudioRelay = { checked ->
                        audioRelay = checked
                        ServiceStateStore.setAudioRelayEnabled(context, checked)
                    },
                    onBatterySettings = {
                        val intent = Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS)
                        runCatching { context.startActivity(intent) }
                    },
                    onClearLogs = { ServiceStateStore.clearLogs() }
                )
            }
        }
    }
}

@Composable
private fun ServiceControlTab(
    state: GatewayUiState,
    startOnBoot: Boolean,
    audioRelay: Boolean,
    onStart: () -> Unit,
    onStop: () -> Unit,
    onOpenPanel: () -> Unit,
    onToggleBoot: (Boolean) -> Unit,
    onToggleAudioRelay: (Boolean) -> Unit,
    onBatterySettings: () -> Unit,
    onClearLogs: () -> Unit,
) {
    Column(
        modifier = Modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(16.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp)
    ) {
        // Mandatory open-source & read-only disclaimer
        Card(
            colors = CardDefaults.cardColors(containerColor = Color(0xFF1E1B11)),
            modifier = Modifier.fillMaxWidth()
        ) {
            Text(
                text = ServiceStateStore.DISCLAIMER,
                color = Color(0xFFF6D38B),
                fontSize = 12.sp,
                modifier = Modifier.padding(12.dp)
            )
        }

        // Start / Stop Controls
        Card(
            colors = CardDefaults.cardColors(containerColor = Color(0xFF171F27)),
            modifier = Modifier.fillMaxWidth()
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
                Text("Controle do Gateway", fontWeight = FontWeight.SemiBold, color = Color(0xFFE6EDF3))
                if (state.lastError.isNotEmpty()) {
                    Text("Erro: ${state.lastError}", color = Color(0xFFEF4444), fontSize = 12.sp)
                }
                Row(horizontalArrangement = Arrangement.spacedBy(10.dp), modifier = Modifier.fillMaxWidth()) {
                    if (!state.running) {
                        Button(onClick = onStart, modifier = Modifier.weight(1f)) {
                            Text("Iniciar Gateway")
                        }
                    } else {
                        Button(
                            onClick = onStop,
                            colors = ButtonDefaults.buttonColors(
                                containerColor = Color(0xFF991B1B),
                                contentColor = Color.White
                            ),
                            modifier = Modifier.weight(1f)
                        ) {
                            Text("Parar Gateway")
                        }
                        Button(onClick = onOpenPanel, enabled = state.ready, modifier = Modifier.weight(1f)) {
                            Text("Abrir Painel")
                        }
                    }
                }
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Text("Iniciar automaticamente no boot", color = Color(0xFFE6EDF3), fontSize = 13.sp)
                    Switch(checked = startOnBoot, onCheckedChange = onToggleBoot)
                }
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Text("Habilitar Audio Relay (/media)", color = Color(0xFFE6EDF3), fontSize = 13.sp)
                    Switch(checked = audioRelay, onCheckedChange = onToggleAudioRelay)
                }
                OutlinedButton(onClick = onBatterySettings, modifier = Modifier.fillMaxWidth()) {
                    Text("Otimização de Bateria (Evitar Doze)")
                }
            }
        }

        // Logs Card
        Card(
            colors = CardDefaults.cardColors(containerColor = Color(0xFF171F27)),
            modifier = Modifier.fillMaxWidth()
        ) {
            Column(modifier = Modifier.padding(14.dp), verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.SpaceBetween,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text("Logs Locais (${state.logs.size})", fontWeight = FontWeight.SemiBold, color = Color(0xFFE6EDF3))
                    OutlinedButton(onClick = onClearLogs) { Text("Limpar") }
                }
                Box(
                    modifier = Modifier
                        .fillMaxWidth()
                        .height(220.dp)
                        .background(Color(0xFF0B1015), RoundedCornerShape(6.dp))
                        .padding(8.dp)
                        .verticalScroll(rememberScrollState())
                ) {
                    Text(
                        text = if (state.logs.isEmpty()) "Aguardando logs do daemon..." else state.logs.joinToString("\n"),
                        color = Color(0xFFB8C7D9),
                        fontSize = 11.sp,
                        fontFamily = FontFamily.Monospace
                    )
                }
            }
        }
    }
}

@SuppressLint("SetJavaScriptEnabled")
@Composable
private fun LocalPanelWebView(
    url: String,
    ready: Boolean,
    onExternalUrl: (Uri) -> Unit,
) {
    if (!ready) {
        Box(modifier = Modifier.fillMaxSize(), contentAlignment = Alignment.Center) {
            Column(horizontalAlignment = Alignment.CenterHorizontally) {
                Text("Aguardando daemon local em $url...", color = Color(0xFF8B9BB0))
                Spacer(Modifier.height(8.dp))
                Text("Inicie o gateway na aba Serviço & Logs.", fontSize = 12.sp, color = Color(0xFF64748B))
            }
        }
        return
    }

    AndroidView(
        modifier = Modifier.fillMaxSize(),
        factory = { ctx ->
            WebView(ctx).apply {
                settings.javaScriptEnabled = true
                settings.domStorageEnabled = true
                settings.cacheMode = WebSettings.LOAD_NO_CACHE
                webViewClient = object : WebViewClient() {
                    override fun shouldOverrideUrlLoading(view: WebView?, request: WebResourceRequest?): Boolean {
                        val target = request?.url?.toString()
                        if (DnsConfigHelper.isAllowedLocalPanelUrl(target)) {
                            return false
                        }
                        request?.url?.let { onExternalUrl(it) }
                        return true
                    }
                }
                loadUrl(url)
            }
        }
    )
}
