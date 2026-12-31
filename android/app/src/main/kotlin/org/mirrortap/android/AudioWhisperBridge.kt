package org.mirrortap.android

import android.media.AudioFormat
import android.media.MediaCodec
import android.media.MediaExtractor
import android.media.MediaFormat
import org.json.JSONObject
import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.io.BufferedReader
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.InputStreamReader
import java.io.RandomAccessFile
import java.net.HttpURLConnection
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.URL
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.security.MessageDigest
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.math.roundToInt

/**
 * Local loopback (127.0.0.1) bridge hosted inside MirrorTapService on Android:
 * 1) Decodes OGG/Opus (via native libmirrortap_opusdec.so when present, with MediaExtractor+MediaCodec fallback)
 *    plus M4A/AAC/MP3/AMR/WAV into 16 kHz mono 16-bit PCM WAV;
 * 2) Spawns NDK-compiled libwhisper_server.so on demand using user-downloaded GGML models and automatically
 *    hibernates it after idle timeout to release mobile RAM.
 */
class AudioWhisperBridge(
    private val authToken: String,
    private val allowedRoots: List<File>,
    private val resolveWhisperServerBin: () -> File? = { null },
    private val resolveOpusDecBin: () -> File? = { null },
    private val logger: (String) -> Unit = { ServiceStateStore.appendLog(it) },
) {
    private val running = AtomicBoolean(false)
    private var serverSocket: ServerSocket? = null
    private val executor = Executors.newFixedThreadPool(4)
    private var acceptThread: Thread? = null
    private var reaperThread: Thread? = null

    private val whisperLock = Any()
    private var whisperProcess: Process? = null
    private var whisperPort: Int = 0
    private var whisperConfigKey: String = ""
    private var whisperLastTouchMs: Long = 0L
    private var whisperBusyUntilMs: Long = 0L
    private var whisperIdleTimeoutMs: Long = 300_000L

    @Volatile
    var port: Int = 0
        private set

    fun start(): Int {
        if (!running.compareAndSet(false, true)) return port
        val ss = ServerSocket(0, 8, InetAddress.getByName("127.0.0.1"))
        serverSocket = ss
        port = ss.localPort
        acceptThread = Thread({
            while (running.get()) {
                val client = try {
                    ss.accept()
                } catch (_: Exception) {
                    break
                }
                executor.execute { handleClient(client) }
            }
        }, "mirrortap-audio-bridge").apply {
            isDaemon = true
            start()
        }
        reaperThread = Thread({
            while (running.get()) {
                try {
                    Thread.sleep(15_000L)
                } catch (_: InterruptedException) {
                    break
                }
                if (!running.get()) break
                val now = System.currentTimeMillis()
                synchronized(whisperLock) {
                    if (whisperProcess != null &&
                        now >= whisperBusyUntilMs &&
                        whisperLastTouchMs > 0L &&
                        (now - whisperLastTouchMs) >= whisperIdleTimeoutMs
                    ) {
                        logger("[whisper] hibernating local whisper-server after idle timeout (RAM freed)")
                        stopWhisperLocked()
                    }
                }
            }
        }, "mirrortap-whisper-reaper").apply {
            isDaemon = true
            start()
        }
        return port
    }

    fun stop() {
        if (!running.compareAndSet(true, false)) return
        runCatching { serverSocket?.close() }
        serverSocket = null
        acceptThread?.interrupt()
        reaperThread?.interrupt()
        synchronized(whisperLock) {
            stopWhisperLocked()
        }
        executor.shutdownNow()
    }

    private fun handleClient(socket: Socket) {
        socket.use { sock ->
            sock.soTimeout = 30_000
            val input = BufferedInputStream(sock.getInputStream())
            val output = BufferedOutputStream(sock.getOutputStream())

            val reqLine = readHeaderLine(input) ?: return
            val parts = reqLine.split(" ")
            val method = parts.getOrNull(0).orEmpty()
            val path = parts.getOrNull(1).orEmpty()

            var contentLength = 0
            var tokenHeader = ""
            while (true) {
                val line = readHeaderLine(input) ?: break
                if (line.isEmpty()) break
                val colon = line.indexOf(':')
                if (colon > 0) {
                    val key = line.substring(0, colon).trim().lowercase()
                    val value = line.substring(colon + 1).trim()
                    when (key) {
                        "content-length" -> contentLength = value.toIntOrNull() ?: 0
                        "x-mirrortap-bridge-token" -> tokenHeader = value
                    }
                }
            }

            if (method != "POST" || (path != "/decode-wav" && path != "/ensure-whisper" && path != "/touch-whisper" && path != "/stop-whisper")) {
                writeJsonResponse(output, 404, """{"error":"not_found"}""")
                return
            }
            if (!constantTimeEquals(tokenHeader, authToken)) {
                writeJsonResponse(output, 401, """{"error":"unauthorized"}""")
                return
            }
            if (contentLength < 0 || contentLength > 64 * 1024) {
                writeJsonResponse(output, 400, """{"error":"invalid_content_length"}""")
                return
            }

            val reqJson: JSONObject? = if (contentLength > 0) {
                val bodyBytes = ByteArray(contentLength)
                var offset = 0
                while (offset < contentLength) {
                    val n = input.read(bodyBytes, offset, contentLength - offset)
                    if (n <= 0) break
                    offset += n
                }
                runCatching { JSONObject(String(bodyBytes, 0, offset, Charsets.UTF_8)) }.getOrNull()
                    ?: run {
                        writeJsonResponse(output, 400, """{"error":"invalid_json"}""")
                        return
                    }
            } else {
                null
            }

            when (path) {
                "/stop-whisper" -> {
                    synchronized(whisperLock) {
                        stopWhisperLocked()
                    }
                    writeJsonResponse(output, 200, """{"ok":true}""")
                    return
                }

                "/touch-whisper" -> {
                    synchronized(whisperLock) {
                        whisperBusyUntilMs = 0L
                        whisperLastTouchMs = System.currentTimeMillis()
                    }
                    writeJsonResponse(output, 200, """{"ok":true}""")
                    return
                }

                "/ensure-whisper" -> {
                    handleEnsureWhisper(reqJson ?: JSONObject(), output)
                    return
                }
            }

            val inPath = reqJson?.optString("input_path", "")?.trim().orEmpty()
            val outPath = reqJson?.optString("output_path", "")?.trim().orEmpty()
            if (inPath.isEmpty() || outPath.isEmpty()) {
                writeJsonResponse(output, 400, """{"error":"missing_paths"}""")
                return
            }

            val inFile = File(inPath)
            val outFile = File(outPath)
            if (!isPathInsideAllowedRoots(inFile) || !isPathInsideAllowedRoots(outFile)) {
                writeJsonResponse(output, 403, """{"error":"path_outside_sandbox"}""")
                return
            }
            if (!inFile.exists() || !inFile.isFile) {
                writeJsonResponse(output, 404, """{"error":"input_not_found"}""")
                return
            }

            val result = runCatching { decodeToWav16kMono(inFile, outFile) }
            if (result.isSuccess) {
                val bytesWritten = result.getOrDefault(0L)
                writeJsonResponse(output, 200, """{"ok":true,"pcm_bytes":$bytesWritten}""")
            } else {
                val err = sanitizeJsonErr(result.exceptionOrNull()?.message ?: "decode_failed")
                logger("[audiodec] failed decoding ${inFile.name}: $err")
                writeJsonResponse(output, 500, """{"error":"$err"}""")
            }
        }
    }

    private fun handleEnsureWhisper(reqJson: JSONObject, output: BufferedOutputStream) {
        val modelPath = reqJson.optString("model_path", "").trim()
        val vadPath = reqJson.optString("vad_model_path", "").trim()
        val rawLang = reqJson.optString("lang", "auto").trim().ifEmpty { "auto" }
        val lang = if (rawLang.matches(Regex("^[a-zA-Z-]{2,8}$"))) rawLang.lowercase() else "auto"
        val defaultThreads = (Runtime.getRuntime().availableProcessors() / 2).coerceIn(1, 4)
        val threads = reqJson.optInt("threads", defaultThreads).coerceIn(1, 4)
        val idleSec = reqJson.optInt("idle_sec", 300).coerceIn(15, 3600)

        if (modelPath.isEmpty()) {
            writeJsonResponse(output, 400, """{"error":"missing_model_path"}""")
            return
        }
        val modelFile = File(modelPath)
        if (!isPathInsideAllowedRoots(modelFile)) {
            writeJsonResponse(output, 403, """{"error":"model_outside_sandbox"}""")
            return
        }
        if (!modelFile.exists() || !modelFile.isFile || modelFile.length() < 1_000_000L) {
            writeJsonResponse(output, 404, """{"error":"model_not_found"}""")
            return
        }

        var vadFile: File? = null
        if (vadPath.isNotEmpty()) {
            val candidate = File(vadPath)
            if (!isPathInsideAllowedRoots(candidate)) {
                writeJsonResponse(output, 403, """{"error":"vad_outside_sandbox"}""")
                return
            }
            if (candidate.exists() && candidate.isFile && candidate.length() > 50_000L) {
                vadFile = candidate
            }
        }

        val serverBin = resolveWhisperServerBin()
        if (serverBin == null || !serverBin.exists()) {
            writeJsonResponse(output, 500, """{"error":"whisper_server_binary_missing"}""")
            return
        }
        if (!serverBin.canExecute()) {
            runCatching { serverBin.setExecutable(true, true) }
        }

        val cfgKey = "${modelFile.canonicalPath}|${vadFile?.canonicalPath.orEmpty()}|$lang|$threads"
        synchronized(whisperLock) {
            val now = System.currentTimeMillis()
            whisperIdleTimeoutMs = idleSec * 1000L
            whisperLastTouchMs = now
            whisperBusyUntilMs = now + 180_000L

            val existing = whisperProcess
            if (existing != null && existing.isAlive && whisperPort > 0 && whisperConfigKey == cfgKey) {
                if (isWhisperHealthy(whisperPort, timeoutMs = 800)) {
                    writeJsonResponse(output, 200, """{"ok":true,"whisper_url":"http://127.0.0.1:$whisperPort"}""")
                    return
                }
            }

            stopWhisperLocked()

            val listenPort = runCatching {
                ServerSocket(0, 4, InetAddress.getByName("127.0.0.1")).use { it.localPort }
            }.getOrDefault(0)
            if (listenPort <= 0) {
                whisperBusyUntilMs = 0L
                writeJsonResponse(output, 500, """{"error":"loopback_port_alloc_failed"}""")
                return
            }

            val cmd = mutableListOf(
                serverBin.absolutePath,
                "-m", modelFile.absolutePath,
                "-l", lang,
                "--host", "127.0.0.1",
                "--port", listenPort.toString(),
                "-t", threads.toString(),
                "-bo", "1",
            )
            if (vadFile != null) {
                cmd.add("--vad")
                cmd.add("--vad-model")
                cmd.add(vadFile.absolutePath)
            }

            val tailLines = ArrayDeque<String>(8)
            val proc = try {
                ProcessBuilder(cmd).apply {
                    directory(modelFile.parentFile ?: allowedRoots.first())
                    redirectErrorStream(true)
                    serverBin.parentFile?.absolutePath?.let { libDir ->
                        environment()["LD_LIBRARY_PATH"] = libDir
                    }
                }.start()
            } catch (e: Exception) {
                whisperBusyUntilMs = 0L
                val err = sanitizeJsonErr(e.message ?: "process_start_failed")
                logger("[whisper] failed starting libwhisper_server.so: $err")
                writeJsonResponse(output, 500, """{"error":"$err"}""")
                return
            }

            Thread({
                runCatching {
                    BufferedReader(InputStreamReader(proc.inputStream)).use { reader ->
                        var line: String?
                        while (reader.readLine().also { line = it } != null) {
                            val trimmed = line?.trim().orEmpty()
                            if (trimmed.isNotEmpty()) {
                                synchronized(tailLines) {
                                    if (tailLines.size >= 8) tailLines.removeFirst()
                                    tailLines.addLast(trimmed)
                                }
                            }
                        }
                    }
                }
            }, "mirrortap-whisper-drain").apply {
                isDaemon = true
                start()
            }

            val deadline = System.currentTimeMillis() + 45_000L
            var ready = false
            while (System.currentTimeMillis() < deadline && running.get()) {
                if (!proc.isAlive) break
                if (isWhisperHealthy(listenPort, timeoutMs = 600)) {
                    ready = true
                    break
                }
                try {
                    Thread.sleep(150L)
                } catch (_: InterruptedException) {
                    break
                }
            }

            if (!ready) {
                val exitInfo = if (!proc.isAlive) "exit=${runCatching { proc.exitValue() }.getOrDefault(-1)}" else "timeout"
                val tail = synchronized(tailLines) { tailLines.joinToString(" | ") }
                runCatching { proc.destroyForcibly() }
                whisperBusyUntilMs = 0L
                val errMsg = sanitizeJsonErr("whisper_not_ready ($exitInfo) $tail".trim())
                logger("[whisper] $errMsg")
                writeJsonResponse(output, 500, """{"error":"$errMsg"}""")
                return
            }

            whisperProcess = proc
            whisperPort = listenPort
            whisperConfigKey = cfgKey
            val readyNow = System.currentTimeMillis()
            whisperLastTouchMs = readyNow
            whisperBusyUntilMs = readyNow + 180_000L
            logger("[whisper] local engine ready on 127.0.0.1:$listenPort (${modelFile.name}, threads=$threads)")
            writeJsonResponse(output, 200, """{"ok":true,"whisper_url":"http://127.0.0.1:$listenPort"}""")
        }
    }

    private fun isWhisperHealthy(listenPort: Int, timeoutMs: Int): Boolean {
        return runCatching {
            val conn = (URL("http://127.0.0.1:$listenPort/").openConnection() as HttpURLConnection).apply {
                requestMethod = "GET"
                connectTimeout = timeoutMs
                readTimeout = timeoutMs
            }
            val code = conn.responseCode
            conn.disconnect()
            code in 200..499
        }.getOrDefault(false)
    }

    private fun stopWhisperLocked() {
        val proc = whisperProcess
        whisperProcess = null
        whisperPort = 0
        whisperConfigKey = ""
        whisperBusyUntilMs = 0L
        if (proc != null) {
            runCatching {
                proc.destroy()
                if (!proc.waitFor(1500, TimeUnit.MILLISECONDS)) {
                    proc.destroyForcibly()
                }
            }
        }
    }

    private fun sanitizeJsonErr(raw: String): String {
        return raw
            .replace("\\", "/")
            .replace("\"", "'")
            .replace("\r", " ")
            .replace("\n", " ")
            .take(240)
    }

    internal fun isPathInsideAllowedRoots(file: File): Boolean {
        val canonical = runCatching { file.canonicalPath }.getOrNull() ?: return false
        for (root in allowedRoots) {
            val rootCanonical = runCatching { root.canonicalPath }.getOrNull() ?: continue
            if (canonical == rootCanonical || canonical.startsWith("$rootCanonical${File.separator}")) {
                return true
            }
        }
        return false
    }

    private fun hasOggMagic(file: File): Boolean {
        return runCatching {
            FileInputStream(file).use { fis ->
                val hdr = ByteArray(4)
                fis.read(hdr) == 4 &&
                    hdr[0] == 'O'.code.toByte() &&
                    hdr[1] == 'g'.code.toByte() &&
                    hdr[2] == 'g'.code.toByte() &&
                    hdr[3] == 'S'.code.toByte()
            }
        }.getOrDefault(false)
    }

    private fun tryDecodeOggOpusNative(inFile: File, outFile: File): Long? {
        if (!hasOggMagic(inFile)) return null
        val bin = resolveOpusDecBin() ?: return null
        if (!bin.exists()) return null
        if (!bin.canExecute()) {
            runCatching { bin.setExecutable(true, true) }
        }
        outFile.parentFile?.mkdirs()
        return runCatching {
            val proc = ProcessBuilder(bin.absolutePath, inFile.absolutePath, outFile.absolutePath).apply {
                directory(outFile.parentFile ?: allowedRoots.first())
                redirectErrorStream(true)
            }.start()
            val outText = StringBuilder()
            val readerThread = Thread({
                runCatching {
                    BufferedReader(InputStreamReader(proc.inputStream)).use { br ->
                        var line: String?
                        while (br.readLine().also { line = it } != null) {
                            if (outText.length < 512) {
                                if (outText.isNotEmpty()) outText.append(" | ")
                                outText.append(line)
                            }
                        }
                    }
                }
            }, "mirrortap-opusdec-read").apply {
                isDaemon = true
                start()
            }
            val finished = proc.waitFor(30, TimeUnit.SECONDS)
            if (!finished) {
                proc.destroyForcibly()
                logger("[audiodec] opusdec timed out on ${inFile.name}")
                return null
            }
            readerThread.join(500)
            val code = proc.exitValue()
            if (code == 0 && outFile.exists() && outFile.length() > 44L) {
                outFile.length() - 44L
            } else {
                logger("[audiodec] opusdec exited $code (${outText.toString().trim()}), falling back to MediaCodec")
                null
            }
        }.getOrNull()
    }

    private fun decodeToWav16kMono(inFile: File, outFile: File): Long {
        outFile.parentFile?.mkdirs()

        tryDecodeOggOpusNative(inFile, outFile)?.let { pcmBytes ->
            return pcmBytes
        }

        val extractor = MediaExtractor()
        var codec: MediaCodec? = null
        val fis = FileInputStream(inFile)
        try {
            extractor.setDataSource(fis.fd)
            var audioTrackIndex = -1
            var inputFormat: MediaFormat? = null
            var mime = ""
            for (i in 0 until extractor.trackCount) {
                val fmt = extractor.getTrackFormat(i)
                val m = fmt.getString(MediaFormat.KEY_MIME).orEmpty()
                if (m.startsWith("audio/")) {
                    audioTrackIndex = i
                    inputFormat = fmt
                    mime = m
                    break
                }
            }
            if (audioTrackIndex < 0 || inputFormat == null) {
                throw IllegalArgumentException("no audio track found")
            }

            extractor.selectTrack(audioTrackIndex)
            var srcSampleRate = if (inputFormat.containsKey(MediaFormat.KEY_SAMPLE_RATE)) {
                inputFormat.getInteger(MediaFormat.KEY_SAMPLE_RATE)
            } else {
                48000
            }
            var srcChannels = if (inputFormat.containsKey(MediaFormat.KEY_CHANNEL_COUNT)) {
                inputFormat.getInteger(MediaFormat.KEY_CHANNEL_COUNT)
            } else {
                1
            }
            var pcmEncoding = AudioFormat.ENCODING_PCM_16BIT

            codec = MediaCodec.createDecoderByType(mime)
            codec.configure(inputFormat, null, null, 0)
            codec.start()

            val targetRate = 16000
            val info = MediaCodec.BufferInfo()
            var inputDone = false
            var outputDone = false

            var srcPos = 0.0
            var havePrev = false
            var prevSample = 0f
            var totalPcmBytes = 0L

            val maxPcmBytes = 38L * 1024L * 1024L // ~20 minutes cap
            val deadlineMs = System.currentTimeMillis() + 45_000L

            FileOutputStream(outFile).use { fos ->
                BufferedOutputStream(fos, 32 * 1024).use { bos ->
                    bos.write(buildWavHeader(0, targetRate, 1, 16))
                    val outChunk = ByteArray(16 * 1024)
                    var outChunkLen = 0

                    fun emitSample(sample: Float) {
                        if (totalPcmBytes >= maxPcmBytes) return
                        val clamped = sample.coerceIn(-1f, 1f)
                        val s16 = (clamped * 32767f).roundToInt().coerceIn(-32768, 32767)
                        outChunk[outChunkLen++] = (s16 and 0xFF).toByte()
                        outChunk[outChunkLen++] = ((s16 ushr 8) and 0xFF).toByte()
                        totalPcmBytes += 2
                        if (outChunkLen >= outChunk.size) {
                            bos.write(outChunk, 0, outChunkLen)
                            outChunkLen = 0
                        }
                    }

                    while (!outputDone && System.currentTimeMillis() < deadlineMs) {
                        if (!inputDone) {
                            val inIdx = codec.dequeueInputBuffer(10_000)
                            if (inIdx >= 0) {
                                val inBuf = codec.getInputBuffer(inIdx)!!
                                val sampleSize = extractor.readSampleData(inBuf, 0)
                                if (sampleSize < 0) {
                                    codec.queueInputBuffer(inIdx, 0, 0, 0L, MediaCodec.BUFFER_FLAG_END_OF_STREAM)
                                    inputDone = true
                                } else {
                                    val pts = extractor.sampleTime.coerceAtLeast(0L)
                                    codec.queueInputBuffer(inIdx, 0, sampleSize, pts, 0)
                                    extractor.advance()
                                }
                            }
                        }

                        val outIdx = codec.dequeueOutputBuffer(info, 10_000)
                        when {
                            outIdx == MediaCodec.INFO_OUTPUT_FORMAT_CHANGED -> {
                                val outFmt = codec.outputFormat
                                if (outFmt.containsKey(MediaFormat.KEY_SAMPLE_RATE)) {
                                    srcSampleRate = outFmt.getInteger(MediaFormat.KEY_SAMPLE_RATE).coerceAtLeast(8000)
                                }
                                if (outFmt.containsKey(MediaFormat.KEY_CHANNEL_COUNT)) {
                                    srcChannels = outFmt.getInteger(MediaFormat.KEY_CHANNEL_COUNT).coerceAtLeast(1)
                                }
                                if (outFmt.containsKey(MediaFormat.KEY_PCM_ENCODING)) {
                                    pcmEncoding = outFmt.getInteger(MediaFormat.KEY_PCM_ENCODING)
                                }
                            }

                            outIdx >= 0 -> {
                                val outBuf = codec.getOutputBuffer(outIdx)
                                if (outBuf != null && info.size > 0 && totalPcmBytes < maxPcmBytes) {
                                    outBuf.position(info.offset)
                                    outBuf.limit(info.offset + info.size)
                                    val step = srcSampleRate.toDouble() / targetRate.toDouble()
                                    val mono = extractMonoFloats(outBuf, info.size, srcChannels, pcmEncoding)
                                    for (s in mono) {
                                        if (!havePrev) {
                                            prevSample = s
                                            havePrev = true
                                            emitSample(s)
                                            srcPos = step
                                            continue
                                        }
                                        while (srcPos <= 1.0) {
                                            val frac = srcPos.toFloat()
                                            val interp = prevSample + (s - prevSample) * frac
                                            emitSample(interp)
                                            srcPos += step
                                        }
                                        srcPos -= 1.0
                                        prevSample = s
                                    }
                                }
                                codec.releaseOutputBuffer(outIdx, false)
                                if ((info.flags and MediaCodec.BUFFER_FLAG_END_OF_STREAM) != 0) {
                                    outputDone = true
                                }
                            }
                        }
                    }

                    if (outChunkLen > 0) {
                        bos.write(outChunk, 0, outChunkLen)
                    }
                    bos.flush()
                }
            }

            RandomAccessFile(outFile, "rw").use { raf ->
                raf.seek(0)
                raf.write(buildWavHeader(totalPcmBytes.toInt(), targetRate, 1, 16))
            }
            return totalPcmBytes
        } finally {
            runCatching { codec?.stop() }
            runCatching { codec?.release() }
            runCatching { extractor.release() }
            runCatching { fis.close() }
        }
    }

    private fun extractMonoFloats(buf: ByteBuffer, sizeBytes: Int, channels: Int, encoding: Int): FloatArray {
        val ch = channels.coerceAtLeast(1)
        return if (encoding == AudioFormat.ENCODING_PCM_FLOAT) {
            val frameBytes = ch * 4
            val frameCount = sizeBytes / frameBytes
            val out = FloatArray(frameCount)
            val dup = buf.slice().order(ByteOrder.LITTLE_ENDIAN)
            for (i in 0 until frameCount) {
                var sum = 0f
                for (c in 0 until ch) {
                    sum += dup.float
                }
                out[i] = sum / ch
            }
            out
        } else {
            val frameBytes = ch * 2
            val frameCount = sizeBytes / frameBytes
            val out = FloatArray(frameCount)
            val dup = buf.slice().order(ByteOrder.LITTLE_ENDIAN)
            for (i in 0 until frameCount) {
                var sum = 0f
                for (c in 0 until ch) {
                    sum += dup.short.toFloat() / 32768f
                }
                out[i] = sum / ch
            }
            out
        }
    }

    companion object {
        fun buildWavHeader(pcmBytes: Int, sampleRate: Int, channels: Int, bitsPerSample: Int): ByteArray {
            val byteRate = sampleRate * channels * (bitsPerSample / 8)
            val blockAlign = channels * (bitsPerSample / 8)
            val bb = ByteBuffer.allocate(44).order(ByteOrder.LITTLE_ENDIAN)
            bb.put("RIFF".toByteArray(Charsets.US_ASCII))
            bb.putInt(36 + pcmBytes)
            bb.put("WAVE".toByteArray(Charsets.US_ASCII))
            bb.put("fmt ".toByteArray(Charsets.US_ASCII))
            bb.putInt(16)
            bb.putShort(1.toShort())
            bb.putShort(channels.toShort())
            bb.putInt(sampleRate)
            bb.putInt(byteRate)
            bb.putShort(blockAlign.toShort())
            bb.putShort(bitsPerSample.toShort())
            bb.put("data".toByteArray(Charsets.US_ASCII))
            bb.putInt(pcmBytes)
            return bb.array()
        }
    }

    private fun readHeaderLine(input: BufferedInputStream): String? {
        val sb = StringBuilder(64)
        var gotAny = false
        while (true) {
            val b = input.read()
            if (b == -1) return if (gotAny) sb.toString() else null
            gotAny = true
            if (b == '\n'.code) break
            if (b != '\r'.code) sb.append(b.toChar())
            if (sb.length > 4096) break
        }
        return sb.toString()
    }

    private fun writeJsonResponse(out: BufferedOutputStream, status: Int, json: String) {
        val body = json.toByteArray(Charsets.UTF_8)
        val reason = when (status) {
            200 -> "OK"
            400 -> "Bad Request"
            401 -> "Unauthorized"
            403 -> "Forbidden"
            404 -> "Not Found"
            else -> "Internal Server Error"
        }
        val hdr = "HTTP/1.1 $status $reason\r\nContent-Type: application/json\r\nContent-Length: ${body.size}\r\nConnection: close\r\n\r\n"
        runCatching {
            out.write(hdr.toByteArray(Charsets.US_ASCII))
            out.write(body)
            out.flush()
        }
    }

    private fun constantTimeEquals(a: String, b: String): Boolean {
        if (a.isEmpty() || b.isEmpty()) return false
        return MessageDigest.isEqual(a.toByteArray(Charsets.UTF_8), b.toByteArray(Charsets.UTF_8))
    }
}
