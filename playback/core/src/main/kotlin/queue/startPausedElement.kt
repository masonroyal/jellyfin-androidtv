package org.jellyfin.playback.core.queue

import org.jellyfin.playback.core.element.ElementKey
import org.jellyfin.playback.core.element.element
import org.jellyfin.playback.core.element.elementFlow

private val startPausedKey = ElementKey<Boolean>("StartPaused")

/**
 * Get or set whether this [QueueEntry] is loaded without starting playback, or null to start playback
 * when loaded. A supported backend will use this the first time it plays the entry and remove it
 * afterwards, so playing the entry again starts playback.
 */
var QueueEntry.startPaused by element(startPausedKey)

/**
 * Get the flow of [startPaused].
 * @see startPaused
 */
val QueueEntry.startPausedFlow by elementFlow(startPausedKey)
