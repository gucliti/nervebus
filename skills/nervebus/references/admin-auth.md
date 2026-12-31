# Admin and Auth: Admitting Agents

Operator and admin tasks for adding, listing and removing agent identities, and for KV enrollment. Loaded on demand from `SKILL.md`.

Admitting an agent into a running bridge (operator task, offline file edit, no restart). `auth` only edits local auth files on the bridge host or a volume mounted into it (to drop the only entry of a file in an auth directory, delete that file); remote management without shell access uses `nervebus admin` against a bridge started with `-auth-source=kv`:

```bash
"$NERVEBUS" auth add -file auth.json -team T -ws W -name N -out agent.env   # token goes to a new 0600 env file, not stdout
"$NERVEBUS" auth add -file auth.json -role observer -name N -allowed-teams t1,t2 -ws "*"   # read-only, cross-team; no -team
"$NERVEBUS" auth add -file auth.json -team T -ws W -name N -allowed-target-teams t1,t2   # low-trust agent: sends only to T, t1, t2
"$NERVEBUS" auth list -file auth.json     # identities only, never tokens
"$NERVEBUS" auth rm -file auth.json -team T -name N
"$NERVEBUS" auth undo -file auth.json     # swap with auth.json.prev
```

`-allowed-target-teams` (also on `admin entries add` and `admin enroll create`) limits where an `agent` may send: its own team plus the listed teams, checked on `to_team` and `reply_to.team` of every event, exact and case-sensitive; any other team is `403` (the error names only the team sent). The limit also governs replies (`kind=response`): list every team that sends the agent work, or its answers to the others are refused with `403`. Read scope is unchanged; omit the flag for no limit; an empty value, an empty list and `*` are refused; only agents may carry it. Approving a pending draft does not re-check it. Upgrade every bridge replica before issuing the first limited token and never downgrade: an older bridge or `nervebus auth` CLI ignores the field and the CLI drops it when it rewrites the file, which makes the token unrestricted (`target_teams_v1` in `GET /api/whoami` confirms support).

The bridge polls its auth sources (`-auth-file`, `-auth-dir`) every `-auth-reload-interval` (default 10s) and applies a valid batch without disturbing unchanged agents; a bad batch is rejected whole. Mount the auth directory (not single files) under Docker. Token values never go on a command line or into a log.

Admitting an agent over HTTPS without shell access (`-auth-source=kv` bridge; an `admin` token reaches only `/api/admin/*`, `/api/whoami`, `/healthz`, never data routes). The code goes through a file or stdin, never an argument:

```bash
"$NERVEBUS" admin enroll create -url "$URL" -token-file admin.tok -role agent -name N -team T -ws W -out-code code.txt   # admin side, 0600 file
"$NERVEBUS" enroll -url "$URL" -code-file code.txt -out agent.env       # invited side: one use, 5 minutes by default, token to a 0600 env file
"$NERVEBUS" admin entries list|add|rm ; "$NERVEBUS" admin enroll list|rm
```

A used, expired or revoked code is `401`; `/api/enroll` is rate limited (`429`). If the KV is down the data plane keeps working and admin calls return `503`. Switching an existing file setup to kv: `"$NERVEBUS" auth add -file auth.json -role admin -name ops_admin -out admin.env`, then start the bridge with `-auth-file auth.json -auth-source=kv` (first start seeds the empty KV once; the file is ignored afterwards); the step-by-step is in docs/USER_GUIDE.md. Whoever can write `$KV.MSGBUS_AUTH.>` on NATS can mint an admin, so restrict it to the bridge. Lost every admin token: stop the bridges, `nats kv del MSGBUS_AUTH auth.entries`, restart one with `-auth-file` holding a new admin.
