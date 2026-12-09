package org.jellyfin.playback.core

import org.jellyfin.playback.core.queue.queue
import kotlin.time.Duration

/**
 * The playback actions a user can ask for with the on-screen controls, media keys or a remote control. A handler
 * decides what each action does. Code that controls the player for any other reason uses [PlayerState] and the queue
 * directly.
 */
interface UserCommandHandler {
	fun pause()
	fun unpause()
	fun stop()

	fun seek(to: Duration)
	fun fastForward(amount: Duration? = null)
	fun rewind(amount: Duration? = null)

	suspend fun next()
	suspend fun previous()
}

/**
 * Applies each action to the player and its queue.
 */
internal class PlayerUserCommandHandler(
	private val manager: PlaybackManager,
) : UserCommandHandler {
	override fun pause() = manager.state.pause()
	override fun unpause() = manager.state.unpause()
	override fun stop() = manager.state.stop()

	override fun seek(to: Duration) = manager.state.seek(to)
	override fun fastForward(amount: Duration?) = manager.state.fastForward(amount)
	override fun rewind(amount: Duration?) = manager.state.rewind(amount)

	override suspend fun next() {
		manager.queue.next()
	}

	override suspend fun previous() {
		// Without an earlier entry to go back to, the current one starts over
		if (manager.queue.previous() == null) manager.state.seek(Duration.ZERO)
	}
}
