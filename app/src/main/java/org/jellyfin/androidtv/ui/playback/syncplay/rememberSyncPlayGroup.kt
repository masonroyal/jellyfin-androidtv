package org.jellyfin.androidtv.ui.playback.syncplay

import androidx.compose.runtime.Composable
import androidx.compose.runtime.State
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.remember
import kotlinx.coroutines.flow.MutableStateFlow
import org.jellyfin.playback.core.PlaybackManager
import org.jellyfin.playback.jellyfin.syncplay.SyncPlayService
import org.jellyfin.sdk.model.api.GroupInfoDto

/**
 * The SyncPlay group this device is a member of, or null when it is in none.
 */
@Composable
fun rememberSyncPlayGroup(playbackManager: PlaybackManager): State<GroupInfoDto?> = remember(playbackManager) {
	playbackManager.getService<SyncPlayService>()?.group ?: MutableStateFlow(null)
}.collectAsState()
