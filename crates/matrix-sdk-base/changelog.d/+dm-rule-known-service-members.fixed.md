The `TwoMembers` DM rule (`Room::compute_is_dm`, `Room::is_dm` and
`Client::get_dm_rooms`) now leaves out of the member count only the service
members known to be active: those whose stored member event says they are
joined or invited, and those with no stored member event whom the server names
among the room's heroes. Users named in the member hints whose member event
isn't stored still count in `Room::active_service_members_count`, for display,
but no longer make a larger room that started as a direct chat look like a DM.
