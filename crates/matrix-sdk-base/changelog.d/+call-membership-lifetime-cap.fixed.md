A MatrixRTC call membership starts no later than the server took it: its
`created_ts` is anchored on the event's `origin_server_ts`, so a sender whose
clock runs fast is in the call, and a start years ahead ends four hours after
the server took it. It counts for at most four hours from that start, whatever
`expires` its sender wrote; a member could write a membership lasting years, and
the room then showed a call for that long. A membership with no start, or one
whose end can't be computed, no longer counts for good, and a stripped call
membership (no server time) isn't kept. The rule is the new
`call_membership_lifetime` module; `RoomInfo::has_active_room_call` and the
other call readings go through it. Known limit: a client that keeps
`created_ts` fixed and grows `expires` (Element's JavaScript SDK) drops out of
the call after four hours.
