Add `Client::spiral_post_artifact_fetch`, which reads an Interactive Post's
artifact with its bound (`spiral_post_artifact_max_bytes()`): it streams the
authenticated download (`/v1/`, or MSC3916's unstable path; never the
unauthenticated one) and stops one chunk past the bound with
`SpiralArtifactFetchError::TooLarge`, and counts an encrypted artifact's
ciphertext before decrypting any of it. It neither reads nor writes the SDK's
media cache, which is keyed by the URL alone: an artifact is fetched anew in
each app session, and the app keeps it in memory by digest and source. The
whole call is bounded at 120 s. A missing artifact is `NotFound`, bytes that
don't decrypt are `Undecryptable`, anything else (a media not sent yet
included) is `Unavailable`.
