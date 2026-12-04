# Agent instructions

## Commits and PRs

- Always run `pre-commit` before committing and pushing changes
- Always link PRs to issues when possible
- PR titles should be human-readable and in the past tense. They should NOT use conventional commit style.
- Every commit must include a `Co-Authored-By` trailer identifying your tool name and version and your underlying model and version. Format (replace all `<…>` placeholders with actual values): `Co-Authored-By: <Tool> <tool-version> / <Model> <model-version> <noreply@vendor-domain>`

## Versioning and changelog

- Bump the version in `pyproject.toml` once per PR when any file under `src/` or `pyproject.toml` itself changes. Do NOT bump for changes that are purely CI/workflow, documentation, or configuration (e.g., GitHub Actions workflows, `AGENTS.md`, `README.md` badges).

## Code style

- Require keyword-only arguments `(*, ...)` for multi-input functions. For any function with exactly one caller-supplied parameter (excluding `self` and `cls`), require positional-only usage with the `/` designator.
- Validate function inputs at runtime with `beartype`. Decorate every function that takes arguments, and every class (above `@dataclass`), with `@beartype.beartype`. Do not hand-write `isinstance` checks on parameters and do not use `pydantic.validate_call`. Click command callbacks are the one exception, since Click already converts and checks their options.
- Always add new imports at the top of the file. The only exception is when a local import is needed to avoid a circular dependency.
- For external dependencies, use the full module import style (e.g., `import xyz; xyz.abc`) rather than `from xyz import abc`.
- For internal imports, always use relative style (e.g., `from .foo import bar`).
- Prefer assigning return values to named locals before `return` when this improves readability and debugger breakpoint placement.
- Avoid excessive em-dashes, colons, and semicolons in written text such as documentation. Prefer breaking into separate, shorter sentences instead.
- Favor defining one-word names for CLI flags, then map those onto longer, more explicit keyword arguments at the API level.
- Keep inline comments sparse. Only explain non-obvious "why", not "what" the code does. Prefer self-documenting code and clear names over narration; do not annotate routine logic.
- The scripts of the agent skills in `skills/` are standalone tools, run on the standard library alone with `python3 -I`. `check_nwb.py` is the exception: it also needs the scientific stack and runs without `-I`. So they skip the `beartype` rule, and a script imports a sibling script by name, since it has no package to import from relatively. Every other rule above applies to them.

## Tests

- To the best of your ability, ensure tests are passing before pushing.
- Follow assertion style: actual on left, expected on right.
- Always mark AI-generated tests with the `ai_generated` pytest marker.
- Use `pytest.mark.parametrize` wherever appropriate to reduce duplication in test cases.
- Avoid importing private API (names with a leading underscore) in tests. Always import from what is publicly exposed through `__init__.py` files.
- When monkeypatching internal imports in tests, target the importing module's binding (e.g., `foo.baz`), not the original definition module (e.g., `foo._bar.baz`).
- `beartype` checks return values as well as arguments, so a mock standing in for a callee must return a value of the annotated type (for example a `pathlib.Path`, not a bare `MagicMock`).

## Module and API conventions

- Never expose private names (those with a leading underscore) in any module's `__all__`.
- Never include code other than imports, `__all__`, simple import errors, or magic `__dir__` overrides in any `__init__.py` file.
- Do not add compatibility aliases when renaming functions. Update all call sites to the canonical name instead.

## Skills

- This repository's agent skills are tracked under `skills/`, one directory per skill, in the open [Agent Skills](https://agentskills.io) format. Each has a `SKILL.md` with `name` and `description` frontmatter, an `apm.yml` manifest beside it, and its `scripts/` and `reference/` files.
- Agents read installed copies from `.agents/skills/` (Codex and others) and `.claude/skills/` (Claude Code). Both are generated and ignored by git, as is all of `.claude/`. A fresh clone has neither until you run `apm install --frozen` (get the tool with `pip install apm-cli`). That restores the skills from `apm.lock.yaml` into both places. If the install fails, report it rather than claiming the skills were loaded.
- Without the install, read the `SKILL.md` under `skills/` whose description matches the task and follow it.
- Edit skills only under `skills/`, never the installed copies. The lockfile records a hash of every installed file, so after any edit under `skills/` run `apm install` and commit the refreshed `apm.lock.yaml` with it. The Skills workflow fails when the two disagree.
- `.claude-plugin/marketplace.json` also publishes the skills as the `pipeline-assessment` plugin of the `dandi-compute-core` marketplace, straight from `skills/`. Other checkouts get them with `/plugin marketplace add dandi-compute/dandi-compute-core` and then `/plugin install pipeline-assessment@dandi-compute-core`. The plugin carries no version of its own, so it follows the commits of this repository.
- The skills keep their records in `docs/assessments/`, whose `README.md` sets the names and the provenance block. Causes already found are not kept in the skills. A run reads them from the earlier records.

### Skill versions

- Every skill is its own [APM](https://microsoft.github.io/apm/) package. `skills/<name>/apm.yml` declares its `name` (the directory name) and `version: "MAJOR.MINOR.PATCH"`. This is the only place a skill's version lives. APM records it in `apm.lock.yaml`, and the records cite it in their provenance block.
- Whoever changes a skill's procedure, scripts or reference files bumps its `apm.yml` version in the same commit. Use MINOR for a changed or added step or section, PATCH for a clarification that changes nothing a run does, and MAJOR when earlier records can no longer be compared with new ones. Typo and pure wording fixes do not bump. A change under `skills/` does not bump the package version in `pyproject.toml`.
- Counting starts at the first merge. A new skill stays at `0.1.0` while its introducing pull request is open.
- Each `apm.yml` also carries a one-line `description` of at most 100 characters written for people (not a copy of the `SKILL.md` description), `author`, `license`, `type: skill`, and `dependencies` only for sibling skills its procedure requires, as `{path: ../<skill>}` under `apm:`. Keep `version`, `author` and `license` out of the `SKILL.md` frontmatter. A new skill also needs an entry in the root `apm.yml`. `tests/skills/test_skill_manifests.py` checks these rules.
