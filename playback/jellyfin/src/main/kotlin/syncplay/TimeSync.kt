package org.jellyfin.playback.jellyfin.syncplay

import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneId
import kotlin.time.Duration
import kotlin.time.toJavaDuration
import kotlin.time.toKotlinDuration
import java.time.Duration as JavaDuration

/**
 * One measurement of the server clock against the local clock.
 *
 * @param offset How far the server clock is ahead of the local clock.
 * @param roundTrip The time the request and the response spent on the network together.
 */
internal data class TimeSyncSample(
	val offset: Duration,
	val roundTrip: Duration,
) {
	/**
	 * The time a message takes to travel one way, assuming both directions take equally long.
	 */
	val ping: Duration get() = roundTrip / 2

	companion object {
		/**
		 * Create a sample from the four timestamps of one request. [requestSent] and [responseReceived] are read
		 * from the local clock, [requestReceived] and [responseSent] from the server clock.
		 */
		fun of(
			requestSent: Instant,
			requestReceived: Instant,
			responseSent: Instant,
			responseReceived: Instant,
		): TimeSyncSample {
			val outbound = JavaDuration.between(requestSent, requestReceived).toKotlinDuration()
			val inbound = JavaDuration.between(responseReceived, responseSent).toKotlinDuration()
			val total = JavaDuration.between(requestSent, responseReceived).toKotlinDuration()
			val processing = JavaDuration.between(requestReceived, responseSent).toKotlinDuration()

			return TimeSyncSample(
				offset = (outbound + inbound) / 2,
				roundTrip = (total - processing).coerceAtLeast(Duration.ZERO),
			)
		}
	}
}

/**
 * Converts between the server clock and the local clock using the most trustworthy of the last [capacity] samples:
 * the one with the shortest round trip.
 */
internal class TimeSync(
	private val capacity: Int = 8,
) {
	private val samples = ArrayDeque<TimeSyncSample>()

	/**
	 * The sample in use, or null when no measurement was added.
	 */
	val best: TimeSyncSample? get() = samples.minByOrNull { it.roundTrip }

	fun add(sample: TimeSyncSample) {
		samples.addLast(sample)
		while (samples.size > capacity) samples.removeFirst()
	}

	fun clear() = samples.clear()

	fun toLocalTime(serverTime: Instant): Instant = serverTime.minus(offset.toJavaDuration())
	fun toServerTime(localTime: Instant): Instant = localTime.plus(offset.toJavaDuration())

	private val offset: Duration get() = best?.offset ?: Duration.ZERO
}

/**
 * The instant of a local date and time in [zone]. When clocks are set back, an hour of local times happens twice.
 * Of the two instants such a time can stand for, the one nearest to [reference] is returned.
 */
internal fun LocalDateTime.toInstantNear(reference: Instant, zone: ZoneId): Instant = zone.rules.getValidOffsets(this)
	.map { offset -> toInstant(offset) }
	.minByOrNull { instant -> JavaDuration.between(reference, instant).abs() }
	?: atZone(zone).toInstant()
