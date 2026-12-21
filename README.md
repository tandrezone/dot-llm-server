# dot-llm-server

MCP server (name `dot-llm`, v1.0.0) that gives an LLM agent a token-efficient view of a project and its `.llm/` folder.
Reconstructed from `dot-llm-server.exe` (tool names, schemas, messages and templates were recovered from the binary's strings; the logic is re-implemented, not decompiled).

## Build / run
    cargo build --release
    # stdio (default): register as an MCP server
    ./target/release/dot-llm-server
    # HTTP: POST /mcp with Bearer token
    DOT_LLM_HTTP=8787 DOT_LLM_ROOTS=/path/a:/path/b DOT_LLM_TOKEN=<16+ chars> ./target/release/dot-llm-server

Needs `git` and `rg` (ripgrep, for `llm_find`) on PATH.

## Environment
| Var | Meaning |
| --- | --- |
| `DOT_LLM_HTTP` | enable HTTP mode: port or `host:port` (default `127.0.0.1:8787`); `--port N` overrides |
| `DOT_LLM_ROOTS` | allowed project roots (PATH-style list; `;` on Windows). Required for HTTP |
| `DOT_LLM_TOKEN` | Bearer token, min 16 chars. Required for HTTP |
| `DOT_LLM_ORIGINS` | comma-separated allowed `Origin` values; requests with any other Origin get 403 |
| `DOT_LLM_SCAFFOLD_ANY` | create `.llm/` even if the folder has no project marker |

## Tools
`llm_context`, `llm_map_dir`, `llm_find`, `llm_diff`, `llm_read_file`, `llm_update_state`,
`llm_queue_next`, `llm_queue_add`, `llm_queue_done`, `llm_feature_log`, `llm_todo`, `llm_workflow`.
Every tool takes an optional `project_path`; it is required in HTTP mode and must sit inside `DOT_LLM_ROOTS`.

## The `.llm/` folder (scaffolded on first use in a project)
| File | Purpose |
| --- | --- |
| `rules.md` | working rules for the agent (workflow, token discipline, model routing, feature log) |
| `map.md` | one line per key dir/file |
| `state.md` | `## Goal / Decisions / Next` handoff, overwritten by `llm_update_state` |
| `queue.md` | `- [ ] [id:T1] [tier:low\|mid\|high] [pri:1-3] [dep:T1,T2] [par:T3,T4] task` |
| `feature.md` | short feature log; full write-ups go to `docs/<slug>.md` |
| `workflows/*.md` | `bugfix`, `feature`, `todo` step lists with tier tags |
