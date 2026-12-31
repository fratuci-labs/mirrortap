package org.mirrortap.android

import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.File
import java.net.HttpURLConnection
import java.net.URL
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.file.Files

class AudioWhisperBridgeTest {

    @Test
    fun buildWavHeaderWritesValid16kMonoPCM() {
        val hdr = AudioWhisperBridge.buildWavHeader(pcmBytes = 32000, sampleRate = 16000, channels = 1, bitsPerSample = 16)
        assertEquals(44, hdr.size)
        assertEquals("RIFF", String(hdr, 0, 4, Charsets.US_ASCII))
        assertEquals("WAVE", String(hdr, 8, 4, Charsets.US_ASCII))
        val bb = ByteBuffer.wrap(hdr).order(ByteOrder.LITTLE_ENDIAN)
        assertEquals(36 + 32000, bb.getInt(4))
        assertEquals(1.toShort(), bb.getShort(20)) // PCM
        assertEquals(1.toShort(), bb.getShort(22)) // mono
        assertEquals(16000, bb.getInt(24)) // sample rate
        assertEquals(32000, bb.getInt(40)) // data chunk size
    }

    @Test
    fun bridgeEnforcesTokenAuthAndSandboxRoots() {
        val root = Files.createTempDirectory("mirrortap-bridge-test").toFile()
        val outside = Files.createTempDirectory("mirrortap-outside-test").toFile()
        val bridge = AudioWhisperBridge(
            authToken = "tok-12345",
            allowedRoots = listOf(root),
            logger = {},
        )
        try {
            val port = bridge.start()
            assertTrue(port > 0)
            assertTrue(bridge.isPathInsideAllowedRoots(File(root, "sub/a.wav")))
            assertFalse(bridge.isPathInsideAllowedRoots(File(outside, "b.wav")))

            // Missing token -> 401
            val c1 = (URL("http://127.0.0.1:$port/stop-whisper").openConnection() as HttpURLConnection).apply {
                requestMethod = "POST"
                doOutput = false
            }
            assertEquals(401, c1.responseCode)
            c1.disconnect()

            // Valid token on /stop-whisper -> 200
            val c2 = (URL("http://127.0.0.1:$port/stop-whisper").openConnection() as HttpURLConnection).apply {
                requestMethod = "POST"
                setRequestProperty("X-MirrorTap-Bridge-Token", "tok-12345")
                doOutput = false
            }
            assertEquals(200, c2.responseCode)
            c2.disconnect()

            // Unknown route -> 404
            val c3 = (URL("http://127.0.0.1:$port/unknown").openConnection() as HttpURLConnection).apply {
                requestMethod = "POST"
                setRequestProperty("X-MirrorTap-Bridge-Token", "tok-12345")
                doOutput = false
            }
            assertEquals(404, c3.responseCode)
            c3.disconnect()
        } finally {
            bridge.stop()
            root.deleteRecursively()
            outside.deleteRecursively()
        }
    }
}
