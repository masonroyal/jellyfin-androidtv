package org.jellyfin.playback.core.queue

import org.jellyfin.playback.core.element.ElementKey
import org.jellyfin.playback.core.element.element
import org.jellyfin.playback.core.element.elementFlow
import kotlin.time.Duration

private val startPositionKey = ElementKey<Duration>("StartPosition")

/**
 * Get or set the position this [QueueEntry] starts playing at, or null to start at the default
 * position. A supported backend will use this the first time it plays the entry and remove it
 * afterwards, so playing the entry again starts at the default position.
 */
var QueueEntry.startPosition by element(startPositionKey)

/**
 * Get the flow of [startPosition].
 * @see startPosition
 */
val QueueEntry.startPositionFlow by elementFlow(startPositionKey)
