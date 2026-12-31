package org.mirrortap.android

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.net.ConnectivityManager
import android.net.LinkProperties
import android.net.Network
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import java.io.BufferedReader
import java.io.File
import java.io.InputStreamReader
import java.net.HttpURLConnection
import java.net.URL
import java.security.SecureRandom
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.concurrent.thread

/**
 * ForegroundService that runs the pure-Go mirrortap static binary (libmirrortap.so)
 * strictly bound to 127.0.0.1:8787 while keeping DNS synchronized across network transitions.
 */
class MirrorTapService : Service() {

    companion object {
        const val ACTION_START = "org.mirrortap.android.action.START"
        const val ACTION_STOP = "org.mirrortap.android.action.STOP"
        private const val CHANNEL_ID = "mirrortap_gateway"
        private const val NOTIFICATION_ID = 1001
        private const val LISTEN_ADDR = "127.0.0.1:8787"

        fun start(context: Context) {
            val intent = Intent(context, MirrorTapService::class.java).setAction(ACTION_START)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
                context.startForegroundService(intent)
            } else {
                context.startService(intent)
            }
        }

        fun stop(context: Context) {
            val intent = Intent(context, MirrorTapService::class.java).setAction(ACTION_STOP)
            context.startService(intent)
        }
    }

    private val shouldRun = AtomicBoolean(false)
    @Volatile private var daemonProcess: Process? = null
    @Volatile private var audioBridge: AudioWhisperBridge? = null
    @Volatile private var bridgeToken: String = ""
    private var networkCallback: ConnectivityManager.NetworkCallback? = null
    private lateinit var dnsFile: File

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onCreate() {
        super.onCreate()
        createNotificationChannel()
        dnsFile = File(File(filesDir, "mirrortap"), "dns_servers.txt")
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent?.action == ACTION_STOP) {
            stopGateway()
            stopSelf()
            return START_NOT_STICKY
        }

        startForegroundCompat(buildNotification("Iniciando gateway somente leitura..."))
        if (shouldRun.compareAndSet(false, true)) {
            startAudioBridge()
            registerDnsWatcher()
            launchDaemonLoop()
        }
        return START_STICKY
    }

    override fun onDestroy() {
        stopGateway()
        super.onDestroy()
    }

    private fun startForegroundCompat(notification: Notification) {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            startForeground(
                NOTIFICATION_ID,
                notification,
                ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC
            )
        } else {
            startForeground(NOTIFICATION_ID, notification)
        }
    }

    private fun registerDnsWatcher() {
        val cm = getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return
        syncActiveDns(cm, cm.getLinkProperties(cm.activeNetwork))

        val cb = object : ConnectivityManager.NetworkCallback() {
            override fun onLinkPropertiesChanged(network: Network, linkProperties: LinkProperties) {
                syncActiveDns(cm, linkProperties)
            }

            override fun onAvailable(network: Network) {
                syncActiveDns(cm, cm.getLinkProperties(network))
            }
        }
        networkCallback = cb
        try {
            cm.registerDefaultNetworkCallback(cb)
        } catch (e: Exception) {
            ServiceStateStore.appendLog("[android] DNS callback warning: ${e.message}")
        }
    }

    private fun unregisterDnsWatcher() {
        val cb = networkCallback ?: return
        networkCallback = null
        val cm = getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager ?: return
        try {
            cm.unregisterNetworkCallback(cb)
        } catch (_: Exception) {
        }
    }

    private fun syncActiveDns(cm: ConnectivityManager, lp: LinkProperties?) {
        val props = lp ?: cm.getLinkProperties(cm.activeNetwork)
        val servers = DnsConfigHelper.formatDnsServers(props?.dnsServers.orEmpty())
        try {
            DnsConfigHelper.writeDnsFileAtomically(dnsFile, servers)
        } catch (e: Exception) {
            ServiceStateStore.appendLog("[android] Failed writing dns_servers.txt: ${e.message}")
        }
    }

    private fun startAudioBridge() {
        val bytes = ByteArray(24)
        SecureRandom().nextBytes(bytes)
        val token = bytes.joinToString("") { "%02x".format(it) }
        bridgeToken = token

        val nativeDir = File(applicationInfo.nativeLibraryDir)
        val bridge = AudioWhisperBridge(
            authToken = token,
            allowedRoots = listOf(filesDir, cacheDir),
            resolveWhisperServerBin = { File(nativeDir, "libwhisper_server.so").takeIf { it.exists() } },
            resolveOpusDecBin = { File(nativeDir, "libmirrortap_opusdec.so").takeIf { it.exists() } },
        )
        try {
            val bridgePort = bridge.start()
            audioBridge = bridge
            ServiceStateStore.appendLog("[android] Local audio/Whisper bridge active on 127.0.0.1:$bridgePort")
        } catch (e: Exception) {
            ServiceStateStore.appendLog("[android] Audio/Whisper bridge start warning: ${e.message}")
        }
    }

    private fun launchDaemonLoop() {
        ServiceStateStore.setRunning(running = true, ready = false)
        thread(name = "mirrortap-supervisor", isDaemon = true) {
            var backoffMs = 1500L
            while (shouldRun.get()) {
                val bin = File(applicationInfo.nativeLibraryDir, "libmirrortap.so")
                if (!bin.exists()) {
                    val msg = "Binário libmirrortap.so não encontrado em ${bin.absolutePath}"
                    ServiceStateStore.appendLog("[android] ERROR: $msg")
                    ServiceStateStore.setRunning(running = false, ready = false, error = msg)
                    shouldRun.set(false)
                    stopSelf()
                    return@thread
                }

                val dataDir = File(filesDir, "mirrortap").apply { mkdirs() }
                val modelsDir = File(dataDir, "models").apply { mkdirs() }
                val mediaTmp = File(cacheDir, "mirrortap-media").apply { mkdirs() }
                val whisperBin = File(applicationInfo.nativeLibraryDir, "libwhisper_server.so")

                val args = mutableListOf(
                    bin.absolutePath,
                    "--listen", LISTEN_ADDR,
                    "--data-dir", dataDir.absolutePath,
                    "--media-temp-dir", mediaTmp.absolutePath,
                    "--dns-file", dnsFile.absolutePath,
                )
                if (ServiceStateStore.isAudioRelayEnabled(this)) {
                    args.add("--enable-audio-relay=true")
                }

                try {
                    val pb = ProcessBuilder(args)
                    pb.redirectErrorStream(true)
                    val env = pb.environment()
                    env["HOME"] = dataDir.absolutePath
                    env["TMPDIR"] = mediaTmp.absolutePath
                    env["SSL_CERT_DIR"] = "/apex/com.android.conscrypt/cacerts:/system/etc/security/cacerts"
                    env["MIRRORTAP_ANDROID_APP"] = "1"
                    env["MIRRORTAP_WHISPER_MODEL_DIR"] = modelsDir.absolutePath
                    env["MIRRORTAP_WHISPER_BINARY_AVAILABLE"] = if (whisperBin.exists()) "1" else "0"
                    audioBridge?.let { b ->
                        if (b.port > 0) {
                            env["MIRRORTAP_WHISPER_BRIDGE_URL"] = "http://127.0.0.1:${b.port}"
                            env["MIRRORTAP_WHISPER_BRIDGE_TOKEN"] = bridgeToken
                        }
                    }

                    ServiceStateStore.appendLog("[android] Starting mirrortap on $LISTEN_ADDR")
                    val proc = pb.start()
                    daemonProcess = proc

                    // Probe /healthz asynchronously to signal UI readiness
                    thread(name = "mirrortap-health", isDaemon = true) {
                        waitUntilHealthy(proc)
                    }

                    BufferedReader(InputStreamReader(proc.inputStream)).use { reader ->
                        var line: String?
                        while (reader.readLine().also { line = it } != null) {
                            ServiceStateStore.appendLog(line!!)
                        }
                    }

                    val exitCode = proc.waitFor()
                    daemonProcess = null
                    ServiceStateStore.setReady(false)
                    if (!shouldRun.get()) break

                    ServiceStateStore.appendLog("[android] Daemon exited with code $exitCode; restarting in ${backoffMs}ms...")
                    updateNotification("Reconectando gateway (exit $exitCode)...")
                    Thread.sleep(backoffMs)
                    backoffMs = (backoffMs * 2).coerceAtMost(15_000L)
                } catch (e: Exception) {
                    daemonProcess = null
                    if (!shouldRun.get()) break
                    val msg = e.message ?: e.javaClass.simpleName
                    ServiceStateStore.appendLog("[android] Spawn error: $msg")
                    ServiceStateStore.setRunning(running = true, ready = false, error = msg)
                    Thread.sleep(backoffMs)
                    backoffMs = (backoffMs * 2).coerceAtMost(15_000L)
                }
            }
            ServiceStateStore.setRunning(running = false, ready = false)
        }
    }

    private fun waitUntilHealthy(proc: Process) {
        for (i in 0 until 40) {
            if (!shouldRun.get() || !proc.isAlive) return
            try {
                val conn = URL("http://$LISTEN_ADDR/healthz").openConnection() as HttpURLConnection
                conn.connectTimeout = 500
                conn.readTimeout = 500
                if (conn.responseCode == 200) {
                    conn.disconnect()
                    ServiceStateStore.setRunning(running = true, ready = true)
                    updateNotification("Ativo (Read-Only) em http://$LISTEN_ADDR")
                    return
                }
                conn.disconnect()
            } catch (_: Exception) {
            }
            Thread.sleep(250)
        }
    }

    private fun stopGateway() {
        shouldRun.set(false)
        unregisterDnsWatcher()
        audioBridge?.stop()
        audioBridge = null
        val proc = daemonProcess
        daemonProcess = null
        if (proc != null) {
            try {
                proc.destroy()
                if (!proc.waitFor(2, java.util.concurrent.TimeUnit.SECONDS)) {
                    proc.destroyForcibly()
                }
            } catch (_: Exception) {
                proc.destroyForcibly()
            }
        }
        ServiceStateStore.appendLog("[android] Gateway stopped.")
        ServiceStateStore.setRunning(running = false, ready = false)
    }

    private fun createNotificationChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val ch = NotificationChannel(
                CHANNEL_ID,
                "MirrorTap Read-Only Gateway",
                NotificationManager.IMPORTANCE_LOW
            ).apply {
                description = "Mantém o gateway passivo mirrortap ativo em 127.0.0.1:8787"
            }
            val nm = getSystemService(NotificationManager::class.java)
            nm?.createNotificationChannel(ch)
        }
    }

    private fun buildNotification(text: String): Notification {
        val openIntent = PendingIntent.getActivity(
            this, 0,
            Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT
        )
        val stopIntent = PendingIntent.getService(
            this, 1,
            Intent(this, MirrorTapService::class.java).setAction(ACTION_STOP),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT
        )
        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setSmallIcon(android.R.drawable.stat_notify_sync)
            .setContentTitle("MirrorTap (Somente Leitura)")
            .setContentText(text)
            .setOngoing(true)
            .setContentIntent(openIntent)
            .addAction(android.R.drawable.ic_menu_close_clear_cancel, "Parar", stopIntent)
            .build()
    }

    private fun updateNotification(text: String) {
        val nm = getSystemService(NotificationManager::class.java)
        nm?.notify(NOTIFICATION_ID, buildNotification(text))
    }
}
