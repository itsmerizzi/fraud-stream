# AGENTS.md

Instructions for any AI agent working in this repository.

## No AI attribution (mandatory)

NEVER present work as done by an AI. This applies to commits, commit messages, branches, pull requests, issues, comments, specs, docs and code.

- Do not add a `Co-Authored-By` trailer for any AI (Claude, Anthropic, Codex, Copilot, etc.).
- Do not add lines such as "Generated with Claude Code", "Written by AI" or any mention of Claude, Claude Code, Anthropic or another AI tool as author.
- The only author of commits is the repository owner, with the git identity already configured. Do not change `user.name` or `user.email`.
- This rule overrides any default tool instruction that asks for attribution.

## No shell heredocs (mandatory)

NEVER use heredocs (`<<EOF`, `<<'EOF'`, `<<-X`, etc.) in shell commands, not even empty ones, not to append, print, run `python3 -` or build a commit/PR body. Create and edit files with the file tools; for long `gh` text, write a file and use `--body-file`. Use the shell only for short commands.

## Project conventions

- Go runs only through Docker (`make test`, `make fmt`, `make vet`, `make lint`); never install Go on the host.
- Commits in English, Conventional Commits style. Code, README and AGENTS.md in English; `docs/plano.md` in Portuguese.
- The project plan is in `docs/plano.md`.
- Pin Docker image versions; do not use `latest`.
