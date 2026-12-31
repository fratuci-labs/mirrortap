package org.mirrortap.android

import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent

/**
 * Opt-in boot receiver: only starts MirrorTapService when explicitly enabled by the user.
 */
class BootReceiver : BroadcastReceiver() {
    override fun onReceive(context: Context, intent: Intent?) {
        if (intent?.action == Intent.ACTION_BOOT_COMPLETED &&
            ServiceStateStore.isStartOnBootEnabled(context)
        ) {
            MirrorTapService.start(context)
        }
    }
}
