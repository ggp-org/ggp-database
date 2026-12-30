# Agent & Contributor Rules (`ggp-database`)

Read `../ggp-appengine/COMPATIBILITY.md` before modifying match ingestion, signature verification, or queries.

## Non-Negotiable Invariants
1. **Backwards-compatible match ingestion (`matches.ggp.org` & `matchbox.ggp.org`)**:
   - Accept match URLs from both `matches.ggp.org` and `matchbox.ggp.org` (both `http://` and `https://`).
   - Verify both legacy `A0` (`SHA1WithRSA`) and modern `A1` (`SHA256WithRSA`) match signatures via `MatchSignatures`, and preserve support for unsigned historical matches without `matchHostPK`.
2. **Backwards-compatible `games.ggp.org` URL handling**:
   - Match both `http://games.ggp.org/...` and `https://games.ggp.org/...` `gameMetaURL` values when querying matches by game.
3. **Immutable GDL & GGP protocol**: Never rely on mutating published `.kif` rulesheets or changing the GGP wire protocol.

Run `../ggp-appengine/tools/ggp check` before committing or deploying.
