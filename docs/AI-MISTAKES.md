# Where AI got it wrong

Raw log for the README's required "Where AI got it wrong" section.
One entry per mistake, from any AI: the architect chat, the Claude Code builder,
or the tester agent.

<!-- Template:
## AI-#: [short title]
- **Date:**
- **Who:** architect chat / builder / tester
- **What it suggested or did:**
- **Why it was wrong:** (concrete scenario: messages, order, what breaks)
- **How we caught it:** (test, checker run, review, reasoning)
- **Fix:**
-->

## Design mistakes in the migration protocol (architect chat), caught on paper in M2

These were all found before any migration code existed, by the builder reviewing
D8-D12 while writing `docs/MIGRATION.md`. Fixes are R1-R13 in `DECISIONS.md`.
The story worth telling: an AI's design had holes, an AI review found them, and
the AI's own fixes created a new hole that a second review pass caught.

## AI-1: Freezing a list of keys instead of a range of positions (H1)
- **Date:** 2026-12-03
- **Who:** architect chat (D10)
- **What it suggested or did:** at PREPARE, the source freezes "exactly the keys it will lose" and "the set of keys to export is fixed".
- **Why it was wrong:** a key that doesn't exist yet isn't in that set. `PREPARE E+1` reaches S; then `RPUSH n x` arrives for a NEW key n in a moving range. n isn't in the frozen list, S still owns it under E, so S applies it and the client gets `:1`. EXPORT walks the old list, so n is never copied; at step 6 S drops or refuses n, and T never had it. An acknowledged write is lost.
- **How we caught it:** builder's M2 review, tracing a key created during the freeze.
- **Fix:** R1: "frozen" is a per-command test on the key's position, `owns(E,key) && !owns(E+1,key)`. Only the export cursor walks a snapshot, which is complete because no new key can appear in a frozen range.

## AI-2: Dropping moved keys after acknowledging (H2)
- **Date:** 2026-12-03
- **Who:** architect chat (D10 step 6)
- **What it suggested or did:** the source drops moved keys "in chunks" after step 6, and the change finishes at step 7 without waiting for the drop.
- **Why it was wrong:** `add-node T` moves k from S to T and finishes while S still has drop chunks queued. `remove-node T` starts at once and imports k (with four new pushes) back into S. S's leftover drop chunk from the first change then deletes k: four acknowledged pushes lost.
- **How we caught it:** builder's M2 review, tracing two back-to-back changes.
- **Fix:** R2: the step-6 acknowledgement waits until the drop has finished (still done in short actor steps).

## AI-3: No epoch guard on IMPORT and PREPARE (H3)
- **Date:** 2026-12-03
- **Who:** architect chat (D10, D12e)
- **What it suggested or did:** "a failed step is retried", without defining failure or guarding against late copies.
- **Why it was wrong:** the coordinator gives up on a slow `IMPORT E+1 k [a,b]` on connection 1 and resends it on connection 2. The change goes on, T installs E+1 and applies `RPUSH k y` -> `[a,b,y]`. Connection 1's old IMPORT finally reaches T and overwrites k with `[a,b]`: y is lost. A late PREPARE could likewise leave a stale freeze marker that blocks the next change forever.
- **How we caught it:** builder's M2 review, checking what "retry" would mean in code (the only existing pattern had a 1s timeout).
- **Fix:** R3: a node accepts `IMPORT e` / `PREPARE e` only while its epoch is below e; migration calls have no timeouts and are retried only after a connection error.

## AI-4: "SET is idempotent, so retrying it is safe" (H5)
- **Date:** 2026-12-03
- **Who:** architect chat (D11a)
- **What it suggested or did:** after a connection broke mid-request, retry reads AND SET (only pushes were treated as unsafe).
- **Why it was wrong:** idempotent is not the same as safe to repeat later. `SET k v1` is sent on connection 1, which breaks with the bytes still unread on the node. The router retries on connection 2; client A gets `+OK`. Client B then sets `v2` -> `+OK`. The node finally processes connection 1's bytes and k becomes `v1` again, overwriting a write acknowledged after A's had finished. mrc-check reports a lost write.
- **How we caught it:** builder's M2 review.
- **Fix:** R5: a request whose outcome is unknown is never retried, except reads.

## AI-5: The fix for AI-2 reopened it (N1)
- **Date:** 2026-12-03
- **Who:** architect chat (R2 combined with D8)
- **What it suggested or did:** R2 made the step-6 ack wait for the drop; D8 says a SETRING for the node's current epoch is acknowledged at once.
- **Why it was wrong:** the coordinator's step-6 SETRING is acked late, the connection fails before the ack arrives, and the coordinator retries. The retried SETRING finds the node already at E+1 and is acked immediately, while the drop is still running. AI-2's scenario is back.
- **How we caught it:** builder's second review pass, checking the R1-R9 fixes against the message table.
- **Fix:** R10: while a drop is pending, a SETRING for the current epoch is parked until the drop finishes. A SETRING reply always means the node is fully at that epoch.

## AI-6: "A refused router always finds the new epoch at the coordinator" (N4)
- **Date:** 2026-12-03
- **Who:** architect chat (D10e reasoning, R8); the builder also missed it in two review passes
- **What it suggested or did:** after `-MRCMOVED N`, keep fetching until the coordinator publishes an epoch >= N.
- **Why it was wrong:** targets install E+1 at step 4, before E+1 is published at step 5. A router two changes behind is refused by such a target with `MRCMOVED E+1` while the coordinator still publishes E, so it fetches in a tight loop, and a key that isn't even moving stalls until step 5, although ring E already routed it to its correct owner.
- **How we caught it:** builder, while writing the progress argument of the proof (section 8).
- **Fix:** R13 (replaces R8): any fetched ring newer than the view is installed and tried; only if refused again with nothing newer does the router back off and fetch again.

## Builder mistakes, caught by testing

## AI-7: Tests that asserted the wrong Redis error (M0)
- **Date:** 2026-12-02
- **Who:** builder (M0)
- **What it suggested or did:** `SELECT 9223372036854775807` and `SELECT -9223372036854775808` were tested to return `ERR SELECT is not allowed in cluster mode`.
- **Why it was wrong:** Redis reads the index as a 32-bit int: real Redis 8.10.2 in cluster mode returns `ERR value is out of range, value must between -2147483648 and 2147483647` for anything outside 32 bits. The tests passed because they encoded the same wrong belief as the code.
- **How we caught it:** running the real Redis in cluster mode before confirming S13.
- **Fix:** S13 lists the four checks in Redis's order with exact texts; boundary tests at 2^31 and 2^63.

## AI-8: A port race in tests, reported as passing (M1)
- **Date:** 2026-12-03
- **Who:** builder (M1 steps 4, 9, 10)
- **What it suggested or did:** tests found a free port, released it, then started a node on it, and the builder reported "5 of 5 runs passing" (D7e).
- **Why it was wrong:** between the release and the bind, another process can take the port: a time-of-check/time-of-use race. It failed 4 of 60 runs; 5 clean runs can't catch a 1-in-15 failure.
- **How we caught it:** the builder noticed while writing a later step and ran the tests many more times.
- **Fix:** nodes bind port 0 and tests read the real port from the log (0 failures in 100 runs); D7e note forbids the pattern.

## AI-9: "A bound but non-listening port refuses connections" (M1)
- **Date:** 2026-12-03
- **Who:** builder (M1 steps 11-13)
- **What it suggested or did:** simulated a dead node with a port that was bound but not listening, assuming connections would be refused at once.
- **Why it was wrong:** on macOS such a connection hangs (7.8s measured). The tests passed, just slowly and close to their 10s limits.
- **How we caught it:** a new test with a 500ms limit failed every time.
- **Fix:** dead addresses use `127.0.0.1:1`, which refuses in about 4ms.

## AI-10: A doc comment claiming checks the tests didn't do (Mini 2, found in M0)
- **Date:** 2026-12-01
- **Who:** the Mini 2 builder agent
- **What it suggested or did:** a doc comment said the storage tests checked the "no empty lists" invariant.
- **Why it was wrong:** the test helper never checked it.
- **How we caught it:** the M0 builder read the code against its documentation while copying it.
- **Fix:** every storage test command now goes through a helper that asserts no empty list is left behind.

## AI-11: Over-engineering from a misread failure model (setup)
- **Date:** 2026-12-01
- **Who:** builder (first sanity check)
- **What it suggested or did:** "the node applied the push but the reply got lost", so push retries need request IDs and deduplication on the node.
- **Why it was wrong:** the spec's failure model says the network delivers every message, perhaps slowly, and nothing crashes: replies are late, never lost. The real hazard is a router that gives up waiting and retries.
- **How we caught it:** asked to re-check against the failure model in the spec.
- **Fix:** Q7 -> D11/R5: no request timeouts; pushes are retried only after a refusal or a failure that proves nothing was applied.

## AI-12: Blaming the user's editor for my own file-sync slip (process)
- **Date:** 2026-12-01
- **Who:** architect chat
- **What it suggested or did:** after several edits to `DECISIONS.md` seemed to be "reverted" on the user's Mac, suggested an open editor was saving an old copy over them.
- **Why it was wrong:** the file-copy tool read the architect chat's edited file before it was fully written, so each write delivered the PREVIOUS version. The editor was innocent.
- **How we caught it:** checking the file size on the Mac right after a write: it matched the previous edit, not the new one.
- **Fix:** wait a few seconds after writing, then verify the size on the Mac after every write.

## AI-13: Rewriting files without asking (process, M4 step 3)
- **Date:** 2026-12-03
- **Who:** builder
- **What it suggested or did:** ran `cargo fmt` (which rewrites files) instead of the allow-listed `cargo fmt --check`, and made two edits with `perl -pi` in the shell instead of the edit tool.
- **Why it was wrong:** CLAUDE.md requires asking before every file edit. Shell rewrites skip the edit tool's review, so Goon could not see or approve those changes. Only the step's own test file changed this time, but the same commands could have touched any file.
- **How we caught it:** the builder reported it itself in the step 3 report, after checking `git diff --stat`.
- **Fix:** only `cargo fmt --check`; every file edit goes through the edit tool with Goon's approval. The builder saved the rule to its memory.
- **Follow-up (Part B item 1):** removing a temporary diagnostic with an edit that replaced text by an empty string joined two lines; `cargo fmt --check` caught it and a second edit fixed it before any commit. Shows why `--check` (report, don't rewrite) is the right tool.

## AI-14: A flaky M3 test that passed the 5-run check (testing, found in M4 step 4)
- **Date:** 2026-12-03
- **Who:** builder (M3 tests)
- **What it suggested or did:** M3's `routed_change` tests passed "5 runs in a row" (D7e) and were merged. One of them also checks correctness with a sleep (`done > 0 && done < 60` after 300ms at `routed_change.rs:102`), after we had already ruled out timing-based asserts in the M3 flaky-test round.
- **Why it was wrong:** the 5 runs were of the test alone, on a quiet machine. Under load (load average ~7, the full suite in parallel) the file fails about 1 run in 5, on `main` too, and one failure is a client-visible G11 error on a push. A 5-run check that never applies load cannot see load-dependent bugs, and a sleep-based check fails whenever the machine is slow.
- **How we caught it:** the builder repeated the suites many times while testing M4 step 4 and compared `main`, the step-3 commit and step 4 in a scratch worktree under the same load.
- **Fix:** M4-G6 (in progress): find the cause of the G11 first (suspected: the test proxy turns its own failed connect into "broke after sending"), fix it, replace the sleep check with a count, and run D7e's 5-run check on the whole workspace suite from now on.

## AI-15: A test proxy that injected failures the spec rules out (testing, found in M4)
- **Date:** 2026-12-03
- **Who:** builder (the testkit proxy, M3-G12)
- **What it suggested or did:** when the proxy's own connect to its target failed, it closed the caller's connection, which the OS had already accepted.
- **Why it was wrong:** the caller had already connected and, for a router, already written its request, so it saw "connection reset after sending". The spec's failure model has no resets (nothing crashes; the network is only slow). In production a router connects to a node directly, and a failed connect means "never sent", a safe retry (Q9). The proxy turned a slow connect into an unknown outcome, so a push got the G11 error: a client-visible failure that the real system would not produce. During a machine-wide loopback stall of ~7.8s, this also made the coordinator refuse a change.
- **How we caught it:** M4 step 4 saw a rare G11 under load. Instead of fixing on a guess (M4-G6), the proxy was instrumented and test logs were added (M4-G7), and loop 2 run 15 caught the stall with the full message order.
- **Fix:** M4-G8: the proxy keeps the caller and retries its own connect with a backoff, so a stall looks like a slow network.

## AI-16: Connect timeouts during validation left undecided (design, found in M4)
- **Date:** 2026-12-03
- **Who:** architect chat and builder (M3-G7 came from the builder's M3 plan; the architect chat approved it next to R12)
- **What it suggested or did:** R12 says a slow node at validation is waited for, never refused, and M3-G7 refuses a change on a connection reset during validation. Neither said what a connect TIMEOUT is.
- **Why it was wrong:** a connect timeout is a definite-looking error that only means "slow". If the coordinator treated it like a reset, a short network stall during `add-node` would refuse the change: `cluster-ctl` exits with an error, mrc-check counts a failed schedule step, and the gate fails, although nothing was wrong with the cluster.
- **How we caught it:** the builder flagged it while reporting the M4-G7 stall, where the coordinator saw a (proxy-made) reset during validation and refused a remove-node.
- **Fix:** M4-G8 item 2: a connect timeout during validation is retried and shown as stuck; refused stays a refusal; reset stays as M3-G7.

## AI-17: A measurement taken at the wrong moment ruled out the real suspect (diagnosis, M4)
- **Date:** 2026-12-03
- **Who:** builder (reported the number) and architect chat (accepted it)
- **What it suggested or did:** the builder reported that a connect stall happened "with only 333 sockets in TIME_WAIT", so TIME_WAIT build-up could not be the cause. The architect chat accepted this and M4-G8 dropped the TIME_WAIT idea.
- **Why it was wrong:** 333 was counted before a 15-run loop started; the stall happened at run 15, by which time thousands of sockets were in TIME_WAIT (5,019 after a similar loop). A number from the start of a loop says nothing about the state at its end. The architect chat should have asked when it was measured before using it to rule a cause out.
- **How we caught it:** the builder noticed while re-running a loop with `netstat` counts taken before and after, and corrected itself in its next report.
- **Fix:** M4-G9: TIME_WAIT is the prime suspect again; gate runs record the TIME_WAIT count taken right before each run. Lesson: a measurement used as evidence must be taken at the moment of the failure, and its timing stated with it.
