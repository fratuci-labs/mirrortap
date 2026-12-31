package org.mirrortap.android

import android.content.Context
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update

data class GatewayUiState(
    val running: Boolean = false,
    val ready: Boolean = false,
    val listenUrl: String = "http://127.0.0.1:8787",
    val lastError: String = "",
    val logs: List<String> = emptyList(),
)

object ServiceStateStore {
    const val DISCLAIMER =
        "Aviso: o mirrortap é um utilitário open-source independente, não oficial e estritamente somente leitura (\"AS IS\"), sem vínculo ou endosso de Meta/WhatsApp, Telegram, Discord ou Slack. Conectores não oficiais (QR/userbot) podem violar os termos das plataformas e resultar em bloqueio ou banimento da conta/número. Os autores não assumem nenhuma responsabilidade por banimentos, suspensões ou quaisquer prejuízos/danos — o uso é por conta e risco exclusivos do usuário."

    private const val PREFS_NAME = "mirrortap_prefs"
    private const val KEY_START_ON_BOOT = "start_on_boot"
    private const val KEY_AUDIO_RELAY = "enable_audio_relay"
    private const val MAX_LOG_LINES = 150

    private val _state = MutableStateFlow(GatewayUiState())
    val state: StateFlow<GatewayUiState> = _state.asStateFlow()

    fun setRunning(running: Boolean, ready: Boolean = false, error: String = "") {
        _state.update {
            it.copy(
                running = running,
                ready = if (running) ready else false,
                lastError = error,
            )
        }
    }

    fun setReady(ready: Boolean) {
        _state.update { it.copy(ready = ready) }
    }

    fun appendLog(line: String) {
        val clean = line.trimEnd()
        if (clean.isEmpty()) return
        _state.update { cur ->
            val next = (cur.logs + clean).takeLast(MAX_LOG_LINES)
            cur.copy(logs = next)
        }
    }

    fun clearLogs() {
        _state.update { it.copy(logs = emptyList()) }
    }

    fun isStartOnBootEnabled(context: Context): Boolean =
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .getBoolean(KEY_START_ON_BOOT, false)

    fun setStartOnBootEnabled(context: Context, enabled: Boolean) {
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit().putBoolean(KEY_START_ON_BOOT, enabled).apply()
    }

    fun isAudioRelayEnabled(context: Context): Boolean =
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .getBoolean(KEY_AUDIO_RELAY, false)

    fun setAudioRelayEnabled(context: Context, enabled: Boolean) {
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit().putBoolean(KEY_AUDIO_RELAY, enabled).apply()
    }
}
