# Project Maya on llama-server's port (delve-infra D-73)

Maya 1.2.16 serving DeepSeek-V4.1-Flash (Maya-XS), recorded 2026-12-15 on 127.0.0.1:8080
with three short requests: `/health`, `/props` (an alias, no file; the chat template
shortened), `/slots` (no task id and no token count) and `/metrics` idle after the three
requests, while the second one's prompt was read and while it generated. Of `/metrics`
only what the backend reads is kept (`engine` shortened; `tiers`, `gpu_map`, `hardware`,
`history`, `loop_guard` and the per-request drafting numbers left out).
