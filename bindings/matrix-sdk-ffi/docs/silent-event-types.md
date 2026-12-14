<!-- Copyright 2026 the Spiral authors. Licensed under the Apache License, Version 2.0. -->

# Silent event types (`ClientBuilder.silentEventTypes`)

A client may show an event type of its own without that event being news: a
marker drawn under another message, for instance. No default push rule
matches a custom type, but a room rule does (a room's "all messages" mode is a
`room` rule, which matches every event in the room), and so does the user
mention rule when the event carries `m.mentions`. A client that wants such
types to stay silent names them once, on the client builder:

- Swift: `ClientBuilder.silentEventTypes(eventTypes: [String])`
- Kotlin: `ClientBuilder.silentEventTypes(eventTypes: List<String>)`

## What changes

- Wherever the SDK computes push actions (sync, decryption, back-pagination,
  the notification client), an event of a silent type gets none, whatever
  push rule matches it.
- It therefore counts as neither a notification nor a mention
  (`RoomInfo.numUnreadNotifications`, `numUnreadMentions`).
- `NotificationClient` reports it as `NotificationStatus.EventFilteredOut`,
  even when its push actions couldn't be computed.
- The type is compared exactly with the event's `type`, after decryption: an
  encrypted event that decrypts to a silent type is silent. A **state event**
  of a silent type is silenced too.
- Nothing else changes: timelines, the room list's latest event, unread
  message counts (`numUnreadMessages`) and the server's own counts
  (`notificationCount`, `highlightCount`, computed by the homeserver from
  its push rules) are as before.
- Push actions already computed and stored before the setting are kept.
  Empty by default, which keeps the behaviour of the spec.

## How to call it

Call it on **every** client builder: the sign-in one (a client built for
signing in can become the session's client) and the notification extension's
or push service's, which builds a client of its own.

## Spiral

One type, `com.spiral.tool.skipped`: the cleartext «Not translated» marker an
agent sends under a message its translation Tool skipped
(`docs/DESIGNS/skipped-translation-marker.md`). Spiral's timeline filter
(`spiral_apps.rs`) lets it through as a timeline item, so the apps can draw
the line, and drops a redacted one.
