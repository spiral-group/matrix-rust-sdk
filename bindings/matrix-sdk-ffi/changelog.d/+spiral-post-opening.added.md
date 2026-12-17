Add `LazyTimelineItemProvider::came_in_clear` and `spiral_post_opening`: whether
an Interactive Post runs, by how it came and by its room's encryption. One that
came in the clear in an encrypted room doesn't (`SentInClear`): a homeserver can
write one with anybody's name on it. While the room's encryption isn't known the
answer is `RoomNotKnown`. `Room::spiral_post_live_post` answers `None` for such a
post, and `Room::spiral_post_edit_content` and `_edit_check` refuse it as
`NotEditable`, so no update of it is offered.
