package org.mirrortap.android

import java.io.File
import java.net.Inet6Address
import java.net.InetAddress
import java.net.URI

/**
 * Formats Android system DNS servers for the pure-Go mirrortap daemon (--dns-file)
 * and enforces strict loopback URL checks for the embedded WebView.
 */
object DnsConfigHelper {
    private val defaultFallbacks = listOf("1.1.1.1:53", "8.8.8.8:53")

    fun formatDnsServers(addresses: List<InetAddress>): List<String> {
        val out = LinkedHashSet<String>()
        for (addr in addresses) {
            val raw = addr.hostAddress?.substringBefore('%')?.trim().orEmpty()
            if (raw.isEmpty()) continue
            val formatted = if (addr is Inet6Address || raw.contains(':')) {
                "[$raw]:53"
            } else {
                "$raw:53"
            }
            out.add(formatted)
        }
        out.addAll(defaultFallbacks)
        return out.toList()
    }

    fun writeDnsFileAtomically(target: File, servers: List<String>) {
        target.parentFile?.mkdirs()
        val tmp = File(target.parentFile, "${target.name}.tmp")
        tmp.writeText(servers.joinToString("\n") + "\n")
        if (!tmp.renameTo(target)) {
            target.writeText(servers.joinToString("\n") + "\n")
            tmp.delete()
        }
    }

    fun isAllowedLocalPanelUrl(urlString: String?, allowedPort: Int = 8787): Boolean {
        if (urlString.isNullOrBlank()) return false
        return try {
            val uri = URI(urlString)
            val scheme = uri.scheme?.lowercase() ?: return false
            val host = uri.host?.lowercase() ?: return false
            val port = if (uri.port == -1) 80 else uri.port
            scheme == "http" && (host == "127.0.0.1" || host == "localhost") && port == allowedPort
        } catch (_: Exception) {
            false
        }
    }
}
