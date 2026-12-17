The MatrixRTC session's members follow `matrix_sdk_base::call_membership_lifetime`:
a membership starts no later than the server took it and counts for at most four
hours, whatever its sender wrote, as the room's call state does. A join and
`RtcMembershipContent::new` publish no `expires` longer than those four hours.
