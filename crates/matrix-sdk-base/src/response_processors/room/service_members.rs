// Copyright 2026 the Spiral authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use matrix_sdk_common::timer;
use tracing::warn;

use super::super::Context;
use crate::{RoomInfoNotableUpdateReasons, store::BaseStateStore, sync::RoomUpdates};

/// Recompute the number of active service members of the updated rooms.
///
/// It relies on the room members and member hints stored in the database, so
/// it must run once the rooms' state has been saved.
pub async fn update_for_rooms(
    context: &mut Context,
    room_updates: &RoomUpdates,
    state_store: &BaseStateStore,
) {
    let _timer = timer!(tracing::Level::TRACE, "service_members::update_for_rooms");

    for room in room_updates.iter_all_room_ids().filter_map(|room_id| state_store.room(room_id)) {
        match room.refresh_active_service_members_count().await {
            Ok(true) => {
                let room_id = room.room_id().to_owned();

                context.state_changes.room_infos.insert(room_id.clone(), room.clone_info());
                context
                    .room_info_notable_updates
                    .entry(room_id)
                    .or_default()
                    .insert(RoomInfoNotableUpdateReasons::ACTIVE_SERVICE_MEMBERS);
            }
            Ok(false) => {}
            Err(error) => {
                warn!(room_id = ?room.room_id(), "Failed to count the active service members: {error}");
            }
        }
    }
}
