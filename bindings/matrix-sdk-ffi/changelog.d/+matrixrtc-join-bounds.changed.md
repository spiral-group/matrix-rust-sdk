[**breaking**] `MatrixRtcSession::join` fails with the new `MatrixRtcJoinError`
instead of `ClientError`: `MembersUnavailable` (the ring's member read, 10 s)
and `TimedOut` (the ring not started within 20 s; nobody rung) name the SDK's
own join bounds, and any other failure is `Client { source }`.
