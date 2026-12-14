A recount of a room's service members outside a sync
(`Room::update_active_service_members`, `Room::compute_is_dm`) no longer saves
a count older than the one a sync saved meanwhile: it counts again under the
store lock before it saves.
