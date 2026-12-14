`MatrixRtcSession::join` bounds itself in time: a ring's member read at 10 s,
failing with the new `matrixrtc::Error::MembersUnavailable`; the start of the
ring at 20 s, failing with the new `matrixrtc::Error::JoinTimedOut` (nobody
rung); the ring request at 8 s, failing with the new
`matrixrtc::Error::RingUnconfirmed` (it may have rung); the steps after the
ring don't hold its answer or fail it: a delayed leave staged late (or
restaged) is recorded and kept alive when it lands, its first heartbeat timed
from when it was sent (or cancelled if the call has ended or a re-publish
replaced it), a `leave()` stops the first key round, and a join dropped after
it joined leaves its call at once, so a join retried right away joins and
keeps its call. Nothing is published or rung after the
join has failed, after a `leave()` while it joined, or after its future was
dropped. A dropped join no longer leaves the session stuck joining, and a
membership it published is withdrawn. When the session was busy as a joined
join was dropped, the next `join()` takes that call out itself: its one
`Ended` then arrives during the next `join()`, before any update of the new
call, and an app must not end the new call on it by timing.
