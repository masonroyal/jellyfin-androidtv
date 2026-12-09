package org.jellyfin.playback.core.model

/**
 * Whether the player has media loaded at its current position.
 */
enum class LoadingState {
	/**
	 * Nothing is loaded, or playback reached the end of the media.
	 */
	IDLE,

	/**
	 * Media is being loaded. Playback cannot advance until it is [READY].
	 */
	BUFFERING,

	/**
	 * Media is loaded at the current position. The player may be playing or paused.
	 */
	READY,
}
