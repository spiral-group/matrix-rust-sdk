Add `Room::known_active_service_members_count`, the number of service members
known to be active from a stored member event or the room's heroes, counted
again after every sync like `Room::active_service_members_count`, and
`RoomInfo::known_active_service_member_count`.
