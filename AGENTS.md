# Engineering rules
Read this file and docs/PROGRESS.md first. Consult only relevant sections of
docs/ARCHITECTURE.md, docs/AUDIT.md and docs/ROADMAP.md as needed.

- Verify develop/v2 before editing. Preserve main, v1.0.0, stashes and user edits.
- Never push or merge without approval. Ask before destructive operations or significant architecture changes.
- Preserve databases, volumes and checkpoints. Leave unrelated services alone.
- Keep credentials out of source, output and Docker contexts. Skip .env, virtual environments, logs, checkpoints and generated output during discovery.
- Reuse existing code. Test and debug routine changes autonomously. Report measured results and mark unverified behavior.
- Keep dashboard data traceable to the running pipeline. Document reliability limitations and update docs/PROGRESS.md before handoff.
