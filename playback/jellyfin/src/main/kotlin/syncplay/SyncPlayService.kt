package org.jellyfin.playback.jellyfin.syncplay

import android.os.SystemClock
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.filterIsInstance
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.launchIn
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.plus
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.jellyfin.playback.core.UserCommandHandler
import org.jellyfin.playback.core.backend.PlayerBackendEvent
import org.jellyfin.playback.core.model.LoadingState
import org.jellyfin.playback.core.model.PlayState
import org.jellyfin.playback.core.plugin.PlayerService
import org.jellyfin.playback.core.queue.QueueEntry
import org.jellyfin.playback.core.queue.queue
import org.jellyfin.playback.core.queue.startPaused
import org.jellyfin.playback.core.queue.startPausedFlow
import org.jellyfin.playback.core.queue.startPosition
import org.jellyfin.playback.core.queue.supplier.QueueSupplier
import org.jellyfin.playback.jellyfin.queue.createBaseItemQueueEntry
import org.jellyfin.sdk.api.client.ApiClient
import org.jellyfin.sdk.api.client.extensions.syncPlayApi
import org.jellyfin.sdk.api.client.extensions.timeSyncApi
import org.jellyfin.sdk.api.client.extensions.userLibraryApi
import org.jellyfin.sdk.api.sockets.subscribe
import org.jellyfin.sdk.model.DateTime
import org.jellyfin.sdk.model.api.BufferRequestDto
import org.jellyfin.sdk.model.api.GroupInfoDto
import org.jellyfin.sdk.model.api.GroupUpdate
import org.jellyfin.sdk.model.api.IgnoreWaitRequestDto
import org.jellyfin.sdk.model.api.JoinGroupRequestDto
import org.jellyfin.sdk.model.api.MediaType
import org.jellyfin.sdk.model.api.NextItemRequestDto
import org.jellyfin.sdk.model.api.PingRequestDto
import org.jellyfin.sdk.model.api.PlayQueueUpdate
import org.jellyfin.sdk.model.api.PlayQueueUpdateReason
import org.jellyfin.sdk.model.api.PreviousItemRequestDto
import org.jellyfin.sdk.model.api.ReadyRequestDto
import org.jellyfin.sdk.model.api.SeekRequestDto
import org.jellyfin.sdk.model.api.SendCommand
import org.jellyfin.sdk.model.api.SendCommandType
import org.jellyfin.sdk.model.api.SyncPlayCommandMessage
import org.jellyfin.sdk.model.api.SyncPlayGroupDoesNotExistUpdate
import org.jellyfin.sdk.model.api.SyncPlayGroupJoinedUpdate
import org.jellyfin.sdk.model.api.SyncPlayGroupLeftUpdate
import org.jellyfin.sdk.model.api.SyncPlayGroupUpdateMessage
import org.jellyfin.sdk.model.api.SyncPlayLibraryAccessDeniedUpdate
import org.jellyfin.sdk.model.api.SyncPlayNotInGroupUpdate
import org.jellyfin.sdk.model.api.SyncPlayPlayQueueUpdate
import org.jellyfin.sdk.model.api.SyncPlayUserJoinedUpdate
import org.jellyfin.sdk.model.api.SyncPlayUserLeftUpdate
import org.jellyfin.sdk.model.extensions.inWholeTicks
import org.jellyfin.sdk.model.extensions.ticks
import timber.log.Timber
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneId
import java.util.UUID
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toKotlinDuration
import java.time.Duration as JavaDuration

/**
 * Something that happened in the group that is worth telling the user.
 */
sealed interface SyncPlayNotice {
	data class Joined(val groupName: String) : SyncPlayNotice
	data object JoinFailed : SyncPlayNotice
	data object Left : SyncPlayNotice
	data object Removed : SyncPlayNotice
	data class UserJoined(val userName: String) : SyncPlayNotice
	data class UserLeft(val userName: String) : SyncPlayNotice
	data object UnsupportedItem : SyncPlayNotice
	data object PlaybackFailed : SyncPlayNotice
}

/**
 * Keeps video playback in step with a SyncPlay group on the server.
 *
 * The server decides what the group plays and when. This service joins a group, loads the item the group is on,
 * tells the server when the player is ready, and carries out the server's commands at the time they are due. While
 * the group has an item, the playback actions of the user are sent to the server as requests for the whole group.
 */
@Suppress("TooManyFunctions")
class SyncPlayService(
	private val api: ApiClient,
	private val lifecycle: Lifecycle?,
) : PlayerService(), UserCommandHandler {
	private companion object {
		private val JOIN_TIMEOUT = 10.seconds

		private const val TIME_SYNC_FAST_COUNT = 3
		private val TIME_SYNC_FAST_INTERVAL = 1.seconds
		private val TIME_SYNC_INTERVAL = 60.seconds

		/** How far the player may be from a requested position before it is moved. */
		private val POSITION_TOLERANCE = 50.milliseconds

		/** How long to wait for more seeks from the user before asking the group to seek. */
		private val SEEK_REQUEST_DELAY = 600.milliseconds

		/** How long playback must be stuck loading before the group is asked to wait. */
		private val STALL_REPORT_DELAY = 1500.milliseconds

		private val DRIFT_CHECK_INTERVAL = 1.seconds

		/** A drift up to this size is left alone. */
		private val DRIFT_TOLERANCE = 40.milliseconds

		/** A drift up to this size is made up by playing slightly faster or slower. A larger one by seeking. */
		private val DRIFT_SPEED_LIMIT = 1.seconds
		private const val DRIFT_SPEED_MIN = 0.8f
		private const val DRIFT_SPEED_MAX = 1.25f

		private const val DRIFT_CHECKS_BEFORE_SEEK = 2
		private val DRIFT_SEEK_COOLDOWN = 10.seconds

		/** The first guess of how long a seek to catch up with the group takes. */
		private val CATCH_UP_LEAD_INITIAL = 250.milliseconds
		private val CATCH_UP_LEAD_MAX = 5.seconds

		/** How many seeks in a row may fail to catch up before the group is asked to wait instead. */
		private const val CATCH_UP_ATTEMPTS = 2

		/** How many times the group is asked to wait for this device to catch up while it plays one item. */
		private const val CATCH_UP_WAITS = 2

		/** How long the player may take to load before this device stops playing along with the item. */
		private val LOAD_TIMEOUT = 20.seconds

		/** How long a seek may take to show up as loading before it is assumed to have needed none. */
		private val SEEK_START_TIMEOUT = 300.milliseconds

		/** How long to wait for the group to move on after an item ended before closing the player. */
		private val NEXT_ITEM_TIMEOUT = 3.seconds
	}

	/** The item of the group's queue this device plays along with. */
	private data class FollowedItem(
		val playlistItemId: UUID,
		val itemId: UUID,
	)

	/** Where the group is while it plays: at [position] at the local time [at], advancing in real time. */
	private data class PlayingReference(
		val position: Duration,
		val at: Instant,
	)

	/** A request to join a group. [confirmed] completes with whether the server let this device in. */
	private class PendingJoin(
		val groupId: UUID,
		val confirmed: CompletableDeferred<Boolean> = CompletableDeferred(),
	)

	private class SingleEntryQueueSupplier(private val entry: QueueEntry) : QueueSupplier {
		override val size = 1
		override suspend fun getItem(index: Int): QueueEntry? = entry.takeIf { index == 0 }
	}

	private val scope by lazy { coroutineScope + Dispatchers.Main }
	private val timeSync = TimeSync()

	// Local time is counted from one reading of the device clock, so a later change to that clock does not move
	// the moments commands are due
	private val clockStart = Instant.now()
	private val clockStartNanos = SystemClock.elapsedRealtimeNanos()

	private val _group = MutableStateFlow<GroupInfoDto?>(null)

	/**
	 * The group this device is a member of, or null.
	 */
	val group: StateFlow<GroupInfoDto?> get() = _group.asStateFlow()

	private val _playerRequested = MutableStateFlow(false)

	/**
	 * Whether the group has an item this device plays along with, which needs the video player on screen.
	 */
	val playerRequested: StateFlow<Boolean> get() = _playerRequested.asStateFlow()

	private val _notices = MutableSharedFlow<SyncPlayNotice>(extraBufferCapacity = 16)
	val notices: SharedFlow<SyncPlayNotice> get() = _notices.asSharedFlow()

	private var pendingJoin: PendingJoin? = null
	private var joinJob: Job? = null
	private var socketJob: Job? = null
	private var timeSyncJob: Job? = null
	private var driftJob: Job? = null

	/** Requests to the server are sent one at a time, in the order they were made. */
	private val requestOrder = Mutex()

	private var followed: FollowedItem? = null

	/**
	 * The item of the group this device stopped playing, because it ended or the player failed. When the group seeks
	 * in that item, this device plays along again.
	 */
	private var dropped: FollowedItem? = null

	/** The entry this service put in the player for [followed]. */
	private var loadedEntry: QueueEntry? = null
	private var reference: PlayingReference? = null
	private var lastCommand: SendCommand? = null
	private var lastQueueUpdate: DateTime? = null
	private var ignoringWait = false

	/** Whether the player is loading because of a seek made to catch up with the group. */
	private var catchingUp = false

	/** How far past the group's position a seek to catch up aims, to make up for the time the seek itself takes. */
	private var catchUpLead = CATCH_UP_LEAD_INITIAL

	/** How many times the group was asked to wait for this device to catch up while it plays [followed]. */
	private var catchUpWaits = 0

	/** Whether the playback speed is one this service set to make up drift. */
	private var speedAdjusted = false

	private var loadJob: Job? = null
	private var commandJob: Job? = null
	private var seekRequestJob: Job? = null
	private var stallTimerJob: Job? = null
	private var stallRecoveryJob: Job? = null
	private var nextItemJob: Job? = null

	override suspend fun onInitialize() {
		withContext(Dispatchers.Main) {
			// The server removes a member when its socket closes, which happens shortly after the app is hidden
			lifecycle?.addObserver(LifecycleEventObserver { _, event ->
				if (event == Lifecycle.Event.ON_STOP) leave()
			})
		}

		state.loadingState
			.onEach { loadingState -> onLoadingStateChanged(loadingState) }
			.launchIn(scope)

		state.backendEvents
			.filterIsInstance<PlayerBackendEvent.MediaStreamEnded>()
			.onEach { event -> onItemEnded(event.stream.queueEntry) }
			.launchIn(scope)

		// The play state itself moves on from an error to stopped right away
		state.backendEvents
			.filterIsInstance<PlayerBackendEvent.PlayStateChanged>()
			.onEach { event -> if (event.state == PlayState.ERROR && _playerRequested.value) giveUpOnItem() }
			.launchIn(scope)
	}

	// Membership

	suspend fun getGroups(): List<GroupInfoDto> = withContext(Dispatchers.IO) {
		api.syncPlayApi.syncPlayGetGroups().content
	}

	fun join(groupId: UUID) {
		leave()
		joinJob?.cancel()
		joinJob = scope.launch { joinGroup(groupId) }
	}

	/**
	 * Leave the group. This device stops following the group right away, the server is told afterwards.
	 */
	fun leave() {
		if (_group.value == null && pendingJoin == null) return

		if (_group.value != null) _notices.tryEmit(SyncPlayNotice.Left)
		clearMembership()
		request { api.syncPlayApi.syncPlayLeaveGroup() }
	}

	private suspend fun joinGroup(groupId: UUID) {
		val join = PendingJoin(groupId).also { pendingJoin = it }
		subscribe()
		timeSync.clear()
		measureTime()

		val requested = runCatching {
			inOrder { api.syncPlayApi.syncPlayJoinGroup(JoinGroupRequestDto(groupId)) }
		}.onFailure { Timber.w(it, "Unable to ask to join group $groupId") }.isSuccess

		// The server answers a request to join with a message on the socket only
		val confirmed = requested && withTimeoutOrNull(JOIN_TIMEOUT) { join.confirmed.await() } == true
		if (!confirmed && pendingJoin === join) {
			Timber.w("Joining group $groupId was not confirmed")
			leave()
			_notices.tryEmit(SyncPlayNotice.JoinFailed)
		}
	}

	private fun clearMembership() {
		stopFollowing()
		pendingJoin = null
		joinJob?.cancel()
		socketJob?.cancel()
		timeSyncJob?.cancel()
		driftJob?.cancel()
		lastCommand = null
		lastQueueUpdate = null
		dropped = null
		ignoringWait = false
		_group.value = null
	}

	private fun subscribe() {
		socketJob?.cancel()
		socketJob = scope.launch {
			api.webSocket.subscribe<SyncPlayGroupUpdateMessage>()
				.onEach { message -> onGroupUpdate(message.data) }
				.launchIn(this)

			api.webSocket.subscribe<SyncPlayCommandMessage>()
				.onEach { message -> message.data?.let { command -> onCommand(command) } }
				.launchIn(this)
		}
	}

	private fun onGroupUpdate(update: GroupUpdate) {
		Timber.d("Group update: $update")

		when (update) {
			// Only the answer to the last request to join counts
			is SyncPlayGroupJoinedUpdate -> if (update.data.groupId == pendingJoin?.groupId) {
				_group.value = update.data
				pendingJoin?.confirmed?.complete(true)
				pendingJoin = null
				startTimeSync()
				driftJob?.cancel()
				driftJob = scope.launch { correctDrift() }
				_notices.tryEmit(SyncPlayNotice.Joined(update.data.groupName))
			}

			is SyncPlayUserJoinedUpdate -> {
				_group.update { it?.copy(participants = it.participants + update.data) }
				_notices.tryEmit(SyncPlayNotice.UserJoined(update.data))
			}

			is SyncPlayUserLeftUpdate -> {
				_group.update { it?.copy(participants = it.participants - update.data) }
				_notices.tryEmit(SyncPlayNotice.UserLeft(update.data))
			}

			is SyncPlayPlayQueueUpdate -> if (update.groupId == _group.value?.groupId) onPlayQueue(update.data)

			// May still arrive for a group this device left before joining the current one
			is SyncPlayGroupLeftUpdate -> if (update.groupId == _group.value?.groupId) onRefused()

			// Also the answer to a request to leave made while not a member, which says nothing about a join
			is SyncPlayNotInGroupUpdate -> if (_group.value != null) onRefused()

			is SyncPlayGroupDoesNotExistUpdate,
			is SyncPlayLibraryAccessDeniedUpdate -> onRefused()

			else -> Unit
		}
	}

	/**
	 * The server says this device is not, or can not be, a member of the group.
	 */
	private fun onRefused() {
		if (_group.value != null) {
			_notices.tryEmit(SyncPlayNotice.Removed)
			clearMembership()
		} else {
			pendingJoin?.confirmed?.complete(false)
		}
	}

	// Time

	private fun startTimeSync() {
		timeSyncJob?.cancel()
		timeSyncJob = scope.launch {
			var count = 0
			while (true) {
				measureTime()
				count++
				delay(if (count < TIME_SYNC_FAST_COUNT) TIME_SYNC_FAST_INTERVAL else TIME_SYNC_INTERVAL)
			}
		}
	}

	private suspend fun measureTime() {
		val sample = runCatching {
			withContext(Dispatchers.IO) {
				val requestSent = now()
				val response = api.timeSyncApi.getUtcTime().content
				val responseReceived = now()

				TimeSyncSample.of(
					requestSent = requestSent,
					requestReceived = response.requestReceptionTime.toInstant(),
					responseSent = response.responseTransmissionTime.toInstant(),
					responseReceived = responseReceived,
				)
			}
		}.onFailure { Timber.w(it, "Unable to read the server time") }.getOrNull() ?: return

		timeSync.add(sample)
		Timber.d("Server clock offset ${timeSync.best?.offset}, ping ${sample.ping}")

		// The server uses the ping to decide how far ahead it schedules commands
		if (_group.value != null) request { api.syncPlayApi.syncPlayPing(PingRequestDto(sample.ping.inWholeMilliseconds)) }
	}

	// The SDK reads every server time into the time zone of the device
	private fun DateTime.toInstant(): Instant = toInstantNear(timeSync.toServerTime(now()), ZoneId.systemDefault())
	private fun now(): Instant = clockStart.plusNanos(SystemClock.elapsedRealtimeNanos() - clockStartNanos)
	private fun serverNow(): DateTime = LocalDateTime.ofInstant(timeSync.toServerTime(now()), ZoneId.systemDefault())
	private fun timeUntil(time: Instant): Duration = JavaDuration.between(now(), time).toKotlinDuration()

	// Following the queue

	private fun onPlayQueue(queue: PlayQueueUpdate) {
		val item = queue.playlist.getOrNull(queue.playingItemIndex)
		if (item == null) {
			stopFollowing()
			return
		}

		val startsItem = when (queue.reason) {
			PlayQueueUpdateReason.NEW_PLAYLIST,
			PlayQueueUpdateReason.SET_CURRENT_ITEM,
			PlayQueueUpdateReason.NEXT_ITEM,
			PlayQueueUpdateReason.PREVIOUS_ITEM -> true

			// Changes to the rest of the queue, or to its repeat and shuffle modes
			else -> false
		}
		val isNewUpdate = queue.lastUpdate != lastQueueUpdate
		lastQueueUpdate = queue.lastUpdate

		val current = followed
		val starts = when {
			current == null -> startsItem
			current.playlistItemId != item.playlistItemId -> true
			else -> startsItem && isNewUpdate
		}
		// The server sends the position the item is at by the time of the update
		if (starts) load(FollowedItem(item.playlistItemId, item.itemId), queue.startPositionTicks.ticks)
	}

	private fun load(item: FollowedItem, position: Duration) {
		Timber.i("Group plays item ${item.itemId} from $position")
		cancelPlaybackJobs()
		stopPlayingAlong()
		lastCommand = null
		followed = item
		dropped = null
		catchUpWaits = 0
		// The item the group moved on from must not play on, or end, while the next one is looked up
		if (_playerRequested.value) state.pause()

		loadJob = scope.launch {
			val baseItem = runCatching {
				withContext(Dispatchers.IO) { api.userLibraryApi.getItem(item.itemId).content }
			}.onFailure { Timber.w(it, "Unable to read item ${item.itemId}") }.getOrNull()
			ensureActive()

			if (baseItem == null || baseItem.mediaType != MediaType.VIDEO) {
				stopPlayingItem()
				return@launch
			}
			if (ignoringWait) setIgnoreWait(false)

			val entry = createBaseItemQueueEntry(api, baseItem).apply {
				startPosition = position.takeIf { it > Duration.ZERO }
				startPaused = true
			}

			// Stopping first makes sure the player reports loading for this item, not ready for the last one
			state.stop()
			manager.setUserCommandHandler(this@SyncPlayService)
			loadedEntry = entry
			_playerRequested.value = true
			manager.queue.addSupplier(SingleEntryQueueSupplier(entry))

			if (awaitReady(entry)) reportReady() else giveUpOnItem()
		}
	}

	/**
	 * Wait until the player has loaded enough to play. False when that took too long. With an [entry], the player
	 * must have loaded that entry, not one it was given earlier.
	 */
	private suspend fun awaitReady(entry: QueueEntry? = null): Boolean = withTimeoutOrNull(LOAD_TIMEOUT) {
		entry?.startPausedFlow?.first { startPaused -> startPaused == null }
		state.loadingState.first { it == LoadingState.READY }
	} != null

	/**
	 * Stay a member of the group without playing its current item, which this device is unable to play.
	 */
	private fun stopPlayingItem() {
		Timber.w("Unable to play the item of the group")
		cancelPlaybackJobs()
		stopPlayingAlong()
		// The group must not wait for a device that is not playing along
		setIgnoreWait(true)
		_notices.tryEmit(SyncPlayNotice.UnsupportedItem)
		closePlayer()
	}

	/**
	 * Stop playing the item of the group after the player failed to load it, or to keep up with it.
	 */
	private fun giveUpOnItem() {
		Timber.w("Unable to keep playing along with the group")
		val item = followed ?: dropped
		stopFollowing()
		dropped = item
		// The group must not wait for a device that is not playing along
		setIgnoreWait(true)
		_notices.tryEmit(SyncPlayNotice.PlaybackFailed)
	}

	private fun stopFollowing() {
		cancelPlaybackJobs()
		followed = null
		stopPlayingAlong()
		closePlayer()
	}

	/**
	 * Forget where the group is. Until the next command to resume, the position of the player is not compared with
	 * the group and loading is not reported.
	 */
	private fun stopPlayingAlong() {
		reference = null
		catchingUp = false
		stallTimerJob?.cancel()
		setSpeed(1f)
	}

	/**
	 * Change the playback speed to make up drift. A speed the user chose is left alone until a change is needed.
	 */
	private fun setSpeed(speed: Float) {
		if (speed == 1f && !speedAdjusted) return
		if (state.speed.value != speed) state.setSpeed(speed)
		speedAdjusted = speed != 1f
	}

	private fun closePlayer() {
		loadedEntry = null
		if (manager.userCommands === this) manager.setUserCommandHandler(null)
		if (_playerRequested.value) {
			_playerRequested.value = false
			state.stop()
		}
	}

	private fun cancelPlaybackJobs() {
		loadJob?.cancel()
		commandJob?.cancel()
		seekRequestJob?.cancel()
		stallTimerJob?.cancel()
		stallRecoveryJob?.cancel()
		nextItemJob?.cancel()
	}

	/**
	 * To be called when the video player left the screen. When the group still has an item for this device, the
	 * user closed the player, which leaves the group.
	 */
	fun onPlayerClosed() {
		if (_playerRequested.value) leave()
	}

	private fun setIgnoreWait(ignoreWait: Boolean) {
		ignoringWait = ignoreWait
		request { api.syncPlayApi.syncPlaySetIgnoreWait(IgnoreWaitRequestDto(ignoreWait)) }
	}

	private fun reportReady() {
		val item = followed ?: return
		val position = state.positionInfo.active
		Timber.d("Reporting ready at $position")

		val time = serverNow()
		request {
			api.syncPlayApi.syncPlayReady(
				ReadyRequestDto(
					`when` = time,
					positionTicks = position.inWholeTicks,
					isPlaying = false,
					playlistItemId = item.playlistItemId,
				)
			)
		}
	}

	// Commands from the server

	private fun onCommand(command: SendCommand) {
		if (command.groupId != _group.value?.groupId) return

		val item = followed
		if (item == null) {
			pickUpDropped(command)
			return
		}

		if (command.playlistItemId != item.playlistItemId) {
			Timber.d("Ignoring command for another item: $command")
			return
		}

		// The server repeats its last command when a member reports ready while the group plays. That is of use to
		// a device that waits to resume, not to one that plays along or is about to ask the group to seek.
		val repeated = lastCommand?.let { last -> command.copy(emittedAt = last.emittedAt) == last } == true
		val waitsToResume = reference == null && seekRequestJob?.isActive != true
		if (repeated && command.command == SendCommandType.UNPAUSE && !waitsToResume) return
		lastCommand = command

		Timber.d("Command: $command")
		if (command.command == SendCommandType.STOP) {
			stopFollowing()
			return
		}

		val load = loadJob
		stallTimerJob?.cancel()
		// A command to pause leaves a recovery from a stall running, so the group still hears when this device is ready
		if (command.command != SendCommandType.PAUSE) stallRecoveryJob?.cancel()
		commandJob?.cancel()
		commandJob = scope.launch {
			load?.join()
			// Without a loaded item of the group there is nothing of the group to control
			if (_playerRequested.value) execute(command)
		}
	}

	/**
	 * Play along again when the group seeks in the item this device stopped playing.
	 */
	private fun pickUpDropped(command: SendCommand) {
		val item = dropped ?: return
		val position = command.positionTicks?.ticks ?: return
		if (command.command != SendCommandType.SEEK || command.playlistItemId != item.playlistItemId) return

		load(item, position)
	}

	private suspend fun execute(command: SendCommand) {
		val position = command.positionTicks?.ticks
		val due = timeSync.toLocalTime(command.`when`.toInstant())

		when (command.command) {
			SendCommandType.UNPAUSE -> {
				if (position == null) return

				// Move into place while still paused, so playback can start on time
				if (timeUntil(due) > Duration.ZERO) seekIfAway(position)
				delay(timeUntil(due))

				// A command that is long overdue is caught up with by seeking. A small delay is made up while playing.
				val reference = PlayingReference(position, due)
				val overdue = -timeUntil(due)
				if (overdue > DRIFT_SPEED_LIMIT) catchUp(reference)
				state.unpause()
				this.reference = reference
				Timber.d("Playing $overdue after the command was due")
			}

			SendCommandType.PAUSE -> {
				delay(timeUntil(due))
				stopPlayingAlong()
				state.pause()
				if (position != null) seekIfAway(position)
			}

			SendCommandType.SEEK -> {
				if (position == null) return

				delay(timeUntil(due))
				stopPlayingAlong()
				state.pause()
				state.seek(position)
				if (awaitSeek()) reportReady() else giveUpOnItem()
			}

			SendCommandType.STOP -> stopFollowing()
		}
	}

	private fun seekIfAway(position: Duration) {
		val distance = (state.positionInfo.active - position).absoluteValue
		if (distance > POSITION_TOLERANCE) state.seek(position)
	}

	private suspend fun awaitSeek(): Boolean {
		// A seek shows as loading first. The timeout covers a seek that needed no loading.
		withTimeoutOrNull(SEEK_START_TIMEOUT) { state.loadingState.first { it != LoadingState.READY } }
		return awaitReady()
	}

	// Staying in step

	private suspend fun correctDrift() {
		var checksOverLimit = 0
		var lastSeek = Instant.EPOCH
		var seeksInARow = 0
		var measureLead = false

		while (true) {
			delay(DRIFT_CHECK_INTERVAL)

			val reference = reference
			val drift = reference?.let(::driftFrom)
			if (drift != null) {
				// What is left after a seek to catch up is how far off the guess of its duration was. Seeks vary, so
				// the guess moves half of the way.
				if (measureLead) catchUpLead = (catchUpLead - drift / 2).coerceIn(Duration.ZERO, CATCH_UP_LEAD_MAX)
				measureLead = false
				catchingUp = false
				makeUp(drift)
			}

			when {
				reference == null || drift == null -> checksOverLimit = 0

				drift.absoluteValue <= DRIFT_SPEED_LIMIT -> {
					checksOverLimit = 0
					seeksInARow = 0
				}

				++checksOverLimit >= DRIFT_CHECKS_BEFORE_SEEK && -timeUntil(lastSeek) > DRIFT_SEEK_COOLDOWN -> {
					checksOverLimit = 0
					lastSeek = now()

					if (seeksInARow++ < CATCH_UP_ATTEMPTS || catchUpWaits >= CATCH_UP_WAITS) {
						Timber.i("Seeking to correct a drift of ${drift.inWholeMilliseconds} ms")
						catchUp(reference)
						measureLead = true
					} else {
						// Seeking does not get this device there. The group gets back in step together instead.
						seeksInARow = 0
						catchUpWaits++
						stallRecoveryJob?.cancel()
						stallRecoveryJob = scope.launch { waitForGroup() }
					}
				}
			}
		}
	}

	/**
	 * How far the player is ahead of the group, or null while it is not playing along or is loading.
	 */
	private fun driftFrom(reference: PlayingReference): Duration? {
		if (state.playState.value != PlayState.PLAYING || state.loadingState.value != LoadingState.READY) return null

		val position = state.positionInfo.active
		val drift = position - (reference.position - timeUntil(reference.at))
		Timber.d("Drift from the group: ${drift.inWholeMilliseconds} ms at ${position.inWholeMilliseconds} ms, speed ${state.speed.value}")
		return drift
	}

	/**
	 * Play faster or slower until the next check to make up a small [drift].
	 */
	private fun makeUp(drift: Duration) {
		val speed = when {
			drift.absoluteValue <= DRIFT_TOLERANCE -> 1f
			else -> (1f - (drift / DRIFT_CHECK_INTERVAL).toFloat()).coerceIn(DRIFT_SPEED_MIN, DRIFT_SPEED_MAX)
		}
		setSpeed(speed)
	}

	/**
	 * Jump to where the group is. The loading that follows is not reported to the group: this device is the one
	 * that is late, so the others should not wait for it.
	 */
	private fun catchUp(reference: PlayingReference) {
		setSpeed(1f)
		catchingUp = true
		state.seek(reference.position - timeUntil(reference.at) + catchUpLead)
	}

	private fun onLoadingStateChanged(loadingState: LoadingState) {
		stallTimerJob?.cancel()
		if (loadingState == LoadingState.READY) catchingUp = false
		if (loadingState != LoadingState.BUFFERING || reference == null || catchingUp) return

		stallTimerJob = scope.launch {
			delay(STALL_REPORT_DELAY)
			if (reference == null) return@launch
			stallRecoveryJob?.cancel()
			stallRecoveryJob = scope.launch { waitForGroup() }
		}
	}

	/**
	 * Ask the group to wait until this device has loaded enough to play again.
	 */
	private suspend fun waitForGroup() {
		val item = followed ?: return
		val position = state.positionInfo.active
		Timber.i("Asking the group to wait for this device at $position")

		stopPlayingAlong()
		// The player would resume by itself when loaded, ahead of the server's command to resume
		state.pause()

		val time = serverNow()
		request {
			api.syncPlayApi.syncPlayBuffering(
				BufferRequestDto(
					`when` = time,
					positionTicks = position.inWholeTicks,
					isPlaying = false,
					playlistItemId = item.playlistItemId,
				)
			)
		}

		if (awaitReady()) reportReady() else giveUpOnItem()
	}

	private fun onItemEnded(entry: QueueEntry) {
		val item = followed ?: return
		// Anything else that ends is not the item the group is on
		if (entry !== loadedEntry) return

		// The player has nothing loaded from here on, so commands for the item can not be carried out
		cancelPlaybackJobs()
		stopPlayingAlong()
		followed = null
		dropped = item
		request { api.syncPlayApi.syncPlayNextItem(NextItemRequestDto(item.playlistItemId)) }

		// Nothing follows the last item of the queue
		nextItemJob = scope.launch {
			delay(NEXT_ITEM_TIMEOUT)
			// The group must not wait for this device when it goes back into the item
			setIgnoreWait(true)
			closePlayer()
		}
	}

	// Requests from the user, used while the group has an item for this device

	override fun pause() {
		Timber.d("Asking the group to pause")
		stopPlayingAlong()
		state.pause()
		request { api.syncPlayApi.syncPlayPause() }
	}

	override fun unpause() {
		Timber.d("Asking the group to resume")
		// The group may be playing while only this player is paused, and then sends nothing new
		if (reference != null) state.unpause()
		request { api.syncPlayApi.syncPlayUnpause() }
	}

	override fun stop() = leave()

	override fun seek(to: Duration) {
		// The player moves right away so the seekbar can keep scrubbing. The group follows once the user settles.
		stopPlayingAlong()
		state.seek(to)

		seekRequestJob?.cancel()
		seekRequestJob = scope.launch {
			delay(SEEK_REQUEST_DELAY)
			Timber.d("Asking the group to seek to $to")
			request { api.syncPlayApi.syncPlaySeek(SeekRequestDto(to.inWholeTicks)) }
		}
	}

	override fun fastForward(amount: Duration?) {
		seek(state.positionInfo.active + (amount ?: manager.options.defaultFastForwardAmount()))
	}

	override fun rewind(amount: Duration?) {
		val position = state.positionInfo.active - (amount ?: manager.options.defaultRewindAmount())
		seek(position.coerceAtLeast(Duration.ZERO))
	}

	override suspend fun next() {
		val item = followed ?: return
		request { api.syncPlayApi.syncPlayNextItem(NextItemRequestDto(item.playlistItemId)) }
	}

	override suspend fun previous() {
		val item = followed ?: return
		request { api.syncPlayApi.syncPlayPreviousItem(PreviousItemRequestDto(item.playlistItemId)) }
	}

	private fun request(block: suspend () -> Unit) {
		scope.launch {
			runCatching { inOrder(block) }.onFailure { Timber.w(it, "Request to the group failed") }
		}
	}

	private suspend fun <T> inOrder(block: suspend () -> T): T = requestOrder.withLock {
		withContext(Dispatchers.IO) { block() }
	}
}
