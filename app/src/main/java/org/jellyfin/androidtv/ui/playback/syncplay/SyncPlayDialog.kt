package org.jellyfin.androidtv.ui.playback.syncplay

import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.focus.FocusRequester
import androidx.compose.ui.focus.focusRequester
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import kotlinx.coroutines.ensureActive
import org.jellyfin.androidtv.ui.base.JellyfinTheme
import org.jellyfin.androidtv.ui.base.Text
import org.jellyfin.androidtv.ui.base.button.Button
import org.jellyfin.androidtv.ui.base.dialog.DialogBase
import org.jellyfin.playback.core.PlaybackManager
import org.jellyfin.playback.jellyfin.syncplay.SyncPlayService
import org.jellyfin.sdk.model.api.GroupInfoDto
import org.koin.compose.koinInject
import timber.log.Timber

/**
 * Lists the SyncPlay groups on the server to join one, or offers to leave the current group.
 */
@Composable
fun SyncPlayDialog(
	visible: Boolean,
	onDismissRequest: () -> Unit,
) {
	val playbackManager = koinInject<PlaybackManager>()
	val syncPlay = remember(playbackManager) { playbackManager.getService<SyncPlayService>() } ?: return
	val currentGroup by syncPlay.group.collectAsState()
	var groups by remember { mutableStateOf<List<GroupInfoDto>?>(null) }

	LaunchedEffect(visible, currentGroup) {
		if (!visible) return@LaunchedEffect

		groups = null
		val available = runCatching { syncPlay.getGroups() }
			.onFailure { Timber.w(it, "Unable to list SyncPlay groups") }
			.getOrDefault(emptyList())
		ensureActive()
		groups = available
	}

	DialogBase(
		visible = visible,
		onDismissRequest = onDismissRequest,
	) {
		Column(
			modifier = Modifier
				.width(420.dp)
				.background(JellyfinTheme.colorScheme.surface, RoundedCornerShape(12.dp))
				.padding(24.dp),
			verticalArrangement = Arrangement.spacedBy(8.dp),
		) {
			Text(
				text = "SyncPlay",
				color = JellyfinTheme.colorScheme.onBackground,
				fontWeight = FontWeight.Bold,
			)

			val group = currentGroup
			val availableGroups = groups
			when {
				group != null -> {
					DialogText("In group ${group.groupName} with ${group.participants.joinToString()}")
					DialogButton("Leave group") {
						syncPlay.leave()
						onDismissRequest()
					}
				}

				availableGroups == null -> DialogText("Looking for groups")
				availableGroups.isEmpty() -> DialogText("There are no groups. Create one on another device.")

				else -> GroupButtons(availableGroups) { availableGroup ->
					syncPlay.join(availableGroup.groupId)
					onDismissRequest()
				}
			}

			DialogButton("Close", onClick = onDismissRequest)
		}
	}
}

@Composable
private fun DialogText(text: String) = Text(
	text = text,
	color = JellyfinTheme.colorScheme.onBackground,
)

@Composable
private fun GroupButtons(groups: List<GroupInfoDto>, onClick: (GroupInfoDto) -> Unit) {
	// The list loads after the dialog has opened, when the close button already has the focus
	val firstGroupFocusRequester = remember { FocusRequester() }
	LaunchedEffect(Unit) { firstGroupFocusRequester.requestFocus() }

	groups.forEachIndexed { index, group ->
		DialogButton(
			text = "${group.groupName} (${group.participants.joinToString()})",
			modifier = if (index == 0) Modifier.focusRequester(firstGroupFocusRequester) else Modifier,
			onClick = { onClick(group) },
		)
	}
}

@Composable
private fun DialogButton(text: String, modifier: Modifier = Modifier, onClick: () -> Unit) = Button(
	onClick = onClick,
	modifier = modifier.fillMaxWidth(),
) {
	Text(text)
}
