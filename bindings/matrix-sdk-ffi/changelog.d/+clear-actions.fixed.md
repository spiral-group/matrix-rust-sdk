An Interactive Post action that came in the clear in an encrypted room no longer
counts: a homeserver can write one with anybody's name on it. `SpiralEventObserver`
and `Room::spiral_load_or_fetch_event_with_relations` leave it out, the live-post
read (`Room::spiral_post_live_post`) passes such a marker over, and
`Room::spiral_latest_move_line` has no line for it. Moves made before a room was
encrypted stop counting too. Nothing changes in a room that isn't encrypted, or
for an action this device decrypted. While a room's encryption isn't known, a
relations read that holds such an action asks the server and fails when it gets
no answer within 10 s, and the observer holds the action back until it knows,
asking again by itself in a quiet room.
