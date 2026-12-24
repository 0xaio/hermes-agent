# Workflows disabled

All workflow YAML files and the README.md that used to live in
`.github/workflows/` were removed in this commit.

Why: this Forgejo instance has no Actions runner. Forgejo reads
`.github/workflows/` for compatibility, so every push and PR queued a
run that sat in `waiting` forever (8 stuck runs, #7869-#7878). The
workflows are inherited from upstream and are not going to run here.

The deleted definitions remain in git history (the parent of the
removal commit) and upstream. **Re-importing from upstream will restore
`.github/workflows/` and re-trigger queuing -- delete them again then.**

Kanban: t_47b8ab79
