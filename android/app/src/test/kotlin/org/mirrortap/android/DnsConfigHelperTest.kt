package org.mirrortap.android

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.net.InetAddress

class DnsConfigHelperTest {
    @Test
    fun formatDnsServersHandlesIPv4IPv6AndFallbacks() {
        val addrs = listOf(
            InetAddress.getByName("192.168.1.1"),
            InetAddress.getByName("2606:4700:4700::1111"),
            InetAddress.getByName("1.1.1.1")
        )
        val got = DnsConfigHelper.formatDnsServers(addrs)
        assertEquals(
            listOf("192.168.1.1:53", "[2606:4700:4700:0:0:0:0:1111]:53", "1.1.1.1:53", "8.8.8.8:53"),
            got
        )
    }

    @Test
    fun allowedLocalPanelUrlStrictlyEnforcesLoopback() {
        assertTrue(DnsConfigHelper.isAllowedLocalPanelUrl("http://127.0.0.1:8787/"))
        assertTrue(DnsConfigHelper.isAllowedLocalPanelUrl("http://localhost:8787/api/status"))
        assertFalse(DnsConfigHelper.isAllowedLocalPanelUrl("http://127.0.0.1:9999/"))
        assertFalse(DnsConfigHelper.isAllowedLocalPanelUrl("https://evil.example.com/"))
        assertFalse(DnsConfigHelper.isAllowedLocalPanelUrl("http://192.168.0.10:8787/"))
    }
}
