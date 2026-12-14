`Room::active_service_members_count` is counted again from the stored room
members after every sync that updates the room, instead of being reset to
`None` whenever the member hints or the member counts change. Outside direct
chats nothing used to count it again, so it read as unknown, often zero, in
group rooms. A service member now counts unless their stored member event says
they aren't joined or invited: one whose member event isn't stored (members are
lazy loaded) counts, as the member hints are expected to name the room's
current service members. The count is too high only while a service member
who left is still named in the hints and their leave isn't stored locally.
