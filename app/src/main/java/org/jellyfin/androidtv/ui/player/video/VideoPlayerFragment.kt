package org.jellyfin.androidtv.ui.player.video

import android.os.Bundle
import android.view.LayoutInflater
import android.view.ViewGroup
import androidx.fragment.app.Fragment
import androidx.fragment.compose.content
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.lifecycleScope
import androidx.lifecycle.repeatOnLifecycle
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import org.jellyfin.androidtv.ui.base.BaseScreen
import org.jellyfin.androidtv.ui.playback.VideoQueueManager
import org.jellyfin.androidtv.ui.playback.rewrite.RewriteMediaManager
import org.jellyfin.androidtv.ui.playback.syncplay.SyncPlayPlayerHost
import org.jellyfin.playback.core.PlaybackManager
import org.jellyfin.playback.core.queue.queue
import org.jellyfin.sdk.api.client.ApiClient
import org.koin.android.ext.android.inject
import timber.log.Timber
import kotlin.time.Duration.Companion.milliseconds

class VideoPlayerFragment : Fragment() {
	companion object {
		const val EXTRA_POSITION: String = "position"
		const val EXTRA_SYNC_PLAY: String = "sync_play"
	}

	private val videoQueueManager by inject<VideoQueueManager>()
	private val playbackManager by inject<PlaybackManager>()
	private val api by inject<ApiClient>()
	private val syncPlayPlayerHost by inject<SyncPlayPlayerHost>()
	private val followsSyncPlayGroup get() = arguments?.getBoolean(EXTRA_SYNC_PLAY) == true
	private var closedByGroup = false

	override fun onCreate(savedInstanceState: Bundle?) {
		super.onCreate(savedInstanceState)

		// The SyncPlay service loads the item of the group and decides when it plays
		if (followsSyncPlayGroup) {
			closeWhenGroupHasNoItem()
			return
		}

		// Create a queue from the items added to the legacy video queue
		val items = videoQueueManager.getCurrentVideoQueue().drop(videoQueueManager.getCurrentMediaPosition().takeIf { it >= 0 } ?: 0)
		val queueSupplier = RewriteMediaManager.BaseItemQueueSupplier(
			api = api,
			items = items,
			visibleInScreensaver = false,
			startPosition = arguments?.getInt(EXTRA_POSITION)?.takeIf { it > 0 }?.milliseconds,
		)
		Timber.i("Created a queue with ${queueSupplier.items.size} items")
		playbackManager.queue.clear()
		playbackManager.queue.addSupplier(queueSupplier)

		// Reset playback speed to 1x
		playbackManager.state.setSpeed(1f)

		// Pause player until the initial resume
		playbackManager.state.pause()
	}

	override fun onCreateView(
		inflater: LayoutInflater,
		container: ViewGroup?,
		savedInstanceState: Bundle?
	) = content {
		BaseScreen {
			VideoPlayerScreen()
		}
	}

	override fun onPause() {
		super.onPause()

		if (!followsSyncPlayGroup) playbackManager.state.pause()
	}

	override fun onResume() {
		super.onResume()

		if (!followsSyncPlayGroup) playbackManager.state.unpause()
	}

	override fun onStop() {
		super.onStop()

		// The SyncPlay service stops playback itself, and may already have loaded the next item of the group
		if (followsSyncPlayGroup) return

		playbackManager.state.stop()
	}

	override fun onDestroy() {
		super.onDestroy()

		if (followsSyncPlayGroup) syncPlayPlayerHost.onPlayerClosed(closedByUser = !closedByGroup)
	}

	private fun closeWhenGroupHasNoItem() {
		val syncPlay = syncPlayPlayerHost.syncPlay ?: return

		lifecycleScope.launch {
			repeatOnLifecycle(Lifecycle.State.STARTED) {
				syncPlay.playerRequested.first { requested -> !requested }
				closedByGroup = true
				syncPlayPlayerHost.closePlayer()
			}
		}
	}
}
