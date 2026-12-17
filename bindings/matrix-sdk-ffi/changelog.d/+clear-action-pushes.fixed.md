`NotificationClient::get_notification` and `get_notifications` answer
`EventFilteredOut` for an Interactive Post action that came in the clear in an
encrypted room. The room is encrypted when the server's answer, the app's
`Client` or its store on the disk says so: a notification process keeps its
rooms as they were when it began, so it may not know a room the app joined, or
one encrypted, since.
