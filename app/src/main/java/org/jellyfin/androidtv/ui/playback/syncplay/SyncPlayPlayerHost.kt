package org.jellyfin.androidtv.ui.playback.syncplay

import android.content.Context
import android.widget.Toast
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleOwner
import androidx.lifecycle.flowWithLifecycle
import androidx.lifecycle.lifecycleScope
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach
import org.jellyfin.androidtv.ui.navigation.Destinations
import org.jellyfin.androidtv.ui.navigation.NavigationRepository
import org.jellyfin.playback.core.PlaybackManager
import org.jellyfin.playback.jellyfin.syncplay.SyncPlayNotice
import org.jellyfin.playback.jellyfin.syncplay.SyncPlayService

/**
 * Puts the video player on screen when the SyncPlay group has an item for this device and tells the user what
 * happens in the group. The player screen takes itself away when the group no longer has an item.
 */
class SyncPlayPlayerHost(
	private val context: Context,
	private val playbackManager: PlaybackManager,
	private val navigationRepository: NavigationRepository,
) {
	val syncPlay: SyncPlayService? get() = playbackManager.getService()

	private var playerShown = false

	/** Whether the player of the group is left on screen for other playback to take its place. */
	private var playerReplaced = false

	fun attach(lifecycleOwner: LifecycleOwner) {
		val syncPlay = syncPlay ?: return

		syncPlay.playerRequested
			.flowWithLifecycle(lifecycleOwner.lifecycle, Lifecycle.State.STARTED)
			.onEach { requested -> if (requested) showPlayer() }
			.launchIn(lifecycleOwner.lifecycleScope)

		syncPlay.notices
			.flowWithLifecycle(lifecycleOwner.lifecycle, Lifecycle.State.STARTED)
			.onEach { notice -> Toast.makeText(context, notice.text, Toast.LENGTH_SHORT).show() }
			.launchIn(lifecycleOwner.lifecycleScope)
	}

	private fun showPlayer() {
		if (playerShown) return

		playerShown = true
		navigationRepository.navigate(Destinations.videoPlayerNew(null, syncPlay = true))
	}

	/**
	 * Leave the group to play something else on this device. Returns whether the player of the group is on screen,
	 * which the caller then replaces with what it plays.
	 */
	fun leaveToPlay(): Boolean {
		playerReplaced = playerShown
		syncPlay?.leave()
		return playerReplaced
	}

	/**
	 * To be called by the video player for the group when the group no longer has an item for it.
	 */
	fun closePlayer() {
		if (!playerReplaced) navigationRepository.goBack()
	}

	/**
	 * To be called by the video player for the group when it is gone. The user leaves the group by closing the
	 * player, so [closedByUser] tells that apart from the player closing because the group has no item.
	 */
	fun onPlayerClosed(closedByUser: Boolean) {
		playerShown = false
		playerReplaced = false

		val syncPlay = syncPlay ?: return
		if (closedByUser) syncPlay.onPlayerClosed()
		// The group got an item again while the player was closing
		else if (syncPlay.playerRequested.value) showPlayer()
	}

	// SyncPlay can only be reached in development builds, which is why its texts are not in the string resources
	private val SyncPlayNotice.text
		get() = when (this) {
			is SyncPlayNotice.Joined -> "Joined $groupName"
			SyncPlayNotice.JoinFailed -> "Could not join the group"
			SyncPlayNotice.Left -> "Left the group"
			SyncPlayNotice.Removed -> "No longer in the group"
			is SyncPlayNotice.UserJoined -> "$userName joined the group"
			is SyncPlayNotice.UserLeft -> "$userName left the group"
			SyncPlayNotice.UnsupportedItem -> "This device can't play what the group is playing"
			SyncPlayNotice.PlaybackFailed -> "Playback failed, no longer playing with the group"
		}
}
