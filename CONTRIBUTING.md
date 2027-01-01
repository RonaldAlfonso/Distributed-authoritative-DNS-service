# Contributing

All repository content is written in **English**: code, comments, documentation, commit messages, issues and pull requests.

## Commit messages

We follow [Conventional Commits](https://www.conventionalcommits.org/). Every commit has this structure:

    <type>(<scope>): <subject>

    [optional body]

    [optional footer]

**Rules**
- Subject in the imperative mood, lowercase, no trailing period, at most 72 characters ("add", "fix", "update", not "added" or "adds").
- Body explains *what* and *why*, not *how*; wrap at 72 characters.
- Footer links the issue: `Refs #12` while work continues, `Closes #12` when the commit finishes it.
- One logical change per commit.

**Types**

| Type | Use for |
|------|---------|
| `feat` | new functionality |
| `fix` | bug fix |
| `docs` | documentation only |
| `test` | adding or changing tests |
| `refactor` | code change that neither fixes a bug nor adds a feature |
| `perf` | performance improvement |
| `build` | build system or dependencies |
| `ci` | CI configuration |
| `chore` | maintenance that fits nowhere else |

**Scopes**

For the planning phase, use the issue prefix in lowercase: `sa`, `rq`, `ds`, `ar`, `ts`, `st`.
For code, use the module name: `dns`, `store`, `replication`, `admin`, `net`, `metrics`.

**Examples**

    docs(sa): add BIND survey entry
    docs(ds): define accepted and visible change semantics
    feat(dns): parse compressed names in query messages
    fix(replication): persist vote before replying to candidates
    test(replication): add partition scenario with minority reads
    chore: add .gitkeep to empty docs folders

A commit with a body and a footer:

    docs(sa): add comparison matrix

    Cross-reviewed by the team. Open questions moved to the DS issues.

    Closes #6

## Branches

Format: `<type>/<issue-id>-<short-description>`

Examples: `docs/SA-03-bind-survey`, `feat/dns-message-parser`, `fix/replication-vote-persistence`.

## Pull requests

- Title follows the same format as a commit subject.
- Description includes `Closes #N`.
- At least one teammate reviews before merging into `main`.
- Prefer squash merge, so `main` keeps one conventional commit per change.

## Checks

Every pull request runs `.github/workflows/ci.yml`: the whole suite on Python 3.10; real Docker containers, three Python ones and five Go ones that survive two failures at once; and the Go module (`native/`: `gofmt`, `go vet`, the tests with the race detector, the build of the node, and the live harness driving Go processes). All must pass before a merge. The same commands run on your machine:

    PYTHONPATH=src python3 -m unittest discover -s tests
    P18_DOCKER=1 PYTHONPATH=src python3 -m unittest tests.test_deploy.DockerDeploymentTest      # needs Docker
    (cd native && gofmt -l . && go vet ./... && go test -race ./... && go build -o bin/p18-node ./cmd/p18-node)   # needs Go 1.27
    P18_NODE_COMMAND=native/bin/p18-node PYTHONPATH=src python3 -m unittest tests.test_go_live tests.test_livecluster   # Go processes
    P18_DOCKER=1 PYTHONPATH=src python3 -m unittest tests.test_deploy.GoDockerDeploymentTest   # five Go containers

The workflow uses no third-party action and installs nothing with `pip`, as the service itself does not (docs/operations.md). The scenarios of level 3 run on the processes of the service and take minutes, so they are run by hand (`P18_LEVEL3=all`), not in CI; the older harness on Ray (`--backend ray`) needs Ray.

## Issues

- Titles keep the plan ID: `[SA-03] Survey: authoritative servers`.
- Every issue has an assignee, a milestone and labels.
