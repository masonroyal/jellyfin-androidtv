package org.jellyfin.playback.jellyfin.syncplay

import io.kotest.core.spec.style.FunSpec
import io.kotest.matchers.nulls.shouldBeNull
import io.kotest.matchers.shouldBe
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneId
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class TimeSyncTests : FunSpec({
	val local = Instant.parse("2026-01-01T12:00:00Z")
	fun Instant.plusMillis(millis: Int) = plusMillis(millis.toLong())

	test("a server clock that is ahead gives a positive offset") {
		// The server is 5 seconds ahead, each direction takes 20 ms and the server needs 10 ms
		val sample = TimeSyncSample.of(
			requestSent = local,
			requestReceived = local.plusSeconds(5).plusMillis(20),
			responseSent = local.plusSeconds(5).plusMillis(30),
			responseReceived = local.plusMillis(50),
		)

		sample.offset shouldBe 5.seconds
		sample.roundTrip shouldBe 40.milliseconds
		sample.ping shouldBe 20.milliseconds
	}

	test("a server clock that is behind gives a negative offset") {
		val sample = TimeSyncSample.of(
			requestSent = local,
			requestReceived = local.minusSeconds(3).plusMillis(10),
			responseSent = local.minusSeconds(3).plusMillis(10),
			responseReceived = local.plusMillis(20),
		)

		sample.offset shouldBe (-3).seconds
		sample.roundTrip shouldBe 20.milliseconds
	}

	test("a round trip is never negative") {
		val sample = TimeSyncSample.of(
			requestSent = local,
			requestReceived = local,
			responseSent = local.plusMillis(30),
			responseReceived = local.plusMillis(20),
		)

		sample.roundTrip shouldBe 0.milliseconds
	}

	test("times are unchanged without a sample") {
		val timeSync = TimeSync()

		timeSync.best.shouldBeNull()
		timeSync.toLocalTime(local) shouldBe local
		timeSync.toServerTime(local) shouldBe local
	}

	test("the sample with the shortest round trip is used") {
		val timeSync = TimeSync()
		timeSync.add(TimeSyncSample(offset = 900.milliseconds, roundTrip = 300.milliseconds))
		timeSync.add(TimeSyncSample(offset = 1.seconds, roundTrip = 20.milliseconds))
		timeSync.add(TimeSyncSample(offset = 1200.milliseconds, roundTrip = 150.milliseconds))

		timeSync.best?.offset shouldBe 1.seconds
		timeSync.toServerTime(local) shouldBe local.plusSeconds(1)
		timeSync.toLocalTime(local.plusSeconds(1)) shouldBe local
	}

	test("old samples are dropped") {
		val timeSync = TimeSync(capacity = 2)
		timeSync.add(TimeSyncSample(offset = 1.seconds, roundTrip = 10.milliseconds))
		timeSync.add(TimeSyncSample(offset = 2.seconds, roundTrip = 50.milliseconds))
		timeSync.add(TimeSyncSample(offset = 3.seconds, roundTrip = 40.milliseconds))

		timeSync.best?.offset shouldBe 3.seconds
	}

	test("clearing drops every sample") {
		val timeSync = TimeSync()
		timeSync.add(TimeSyncSample(offset = 1.seconds, roundTrip = 10.milliseconds))
		timeSync.clear()

		timeSync.best.shouldBeNull()
		timeSync.toServerTime(local) shouldBe local
	}

	test("a local time is read in its time zone") {
		val zone = ZoneId.of("Europe/Amsterdam")
		val time = LocalDateTime.parse("2026-07-01T14:00:00")

		time.toInstantNear(local, zone) shouldBe Instant.parse("2026-07-01T12:00:00Z")
	}

	test("a local time that happens twice is read as the instant nearest to the reference") {
		// Clocks in Amsterdam go from 03:00 back to 02:00 at 01:00 UTC on this day
		val zone = ZoneId.of("Europe/Amsterdam")
		val time = LocalDateTime.parse("2026-10-25T02:30:00")
		val firstTime = Instant.parse("2026-10-25T00:30:00Z")
		val secondTime = Instant.parse("2026-10-25T01:30:00Z")

		time.toInstantNear(firstTime.plusSeconds(2), zone) shouldBe firstTime
		time.toInstantNear(secondTime.minusSeconds(2), zone) shouldBe secondTime
	}

	test("a local time that is skipped is read as the time after the clocks went forward") {
		// Clocks in Amsterdam go from 02:00 to 03:00 at 01:00 UTC on this day
		val zone = ZoneId.of("Europe/Amsterdam")
		val time = LocalDateTime.parse("2026-03-29T02:30:00")

		time.toInstantNear(local, zone) shouldBe Instant.parse("2026-03-29T01:30:00Z")
	}
})
