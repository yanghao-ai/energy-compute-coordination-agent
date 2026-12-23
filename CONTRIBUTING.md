# Contributing

Code, documentation, examples, bug reports and questions are all welcome.

Open an issue before you start on something larger. It avoids double work, and design questions come up early.

## Set up

You need Go 1.26, Python 3.10 or newer, and Node.js 22.18 or newer for the dashboard. Work on Linux, on Windows in WSL: the
Python tests and the tests of the meter run nowhere else.

```bash
git clone https://github.com/YOUR-NAME/energy-compute-coordination-agent.git   # your fork
cd energy-compute-coordination-agent

python3 -m venv .venv
. .venv/bin/activate
pip install -r scripts/requirements/requirements-aibrix.txt -r scripts/requirements/requirements-zeus-power.txt
```

## Build and test

No test needs a GPU or a cluster.

| Command | What it does |
| --- | --- |
| `make build` | Builds the three programs into `bin/` |
| `make test-go` | Runs the Go tests with the race detector |
| `make test-python` | Runs the Python tests |
| `make lint` | Runs [golangci-lint](https://golangci-lint.run) 2.12, the version CI uses |
| `make verify-generated` | Checks that the generated protobuf code is current. `make generate-proto` updates it |

A few Python tests need `kubectl`, or a `promtool` named in the environment variable `PROMTOOL`. They are skipped if it is
missing.

For the dashboard:

```bash
cd showcase-dashboard
npm ci
npm run typecheck
npm test
npm run build
```

CI runs the same commands for every pull request.

## Rules for the code

- **Keep values of one setup out of the code.** GPU types, power limits, clocks, request rates, model names and paths are
  inputs. If a number belongs to the method, explain it in the documentation.
- **Refuse instead of guessing.** If a measurement is missing, too old or contradictory, stop with an error that says why.
- **Go:** formatted with `gofmt`, no findings from golangci-lint, errors wrapped with context, a comment for each package.
- **Python:** standard library only. The exceptions are in `scripts/requirements`; explain a new one in the pull request.
- **No TODO comments.** Fix it, or open an issue.
- **Do not edit** the `*.pb.go` files, or `solver.py` and `util.py` in `scripts/lib/energyops_aibrix_solver`. The latter are
  unmodified AIBrix files, and their hash is checked.
- A change to `scripts/energyops-vllm-lifecycle.py` changes its hash. Users then have to deploy it and calibrate again, so say
  so in the changelog.

[ARCHITECTURE.md](ARCHITECTURE.md#where-to-find-each-group) shows where each group is implemented.

## Pull requests

- One topic for each pull request, if possible below 500 changed lines.
- Add a test. For a bug, the test must fail without the fix.
- Update the documentation, and add a line to [CHANGELOG.md](CHANGELOG.md) if users will notice the change.
- If the change affects how energy is counted, how a run is judged or how the controller decides, say what it means for
  older results.
- Say how you tested it. If you used a GPU, name the GPU, the driver and the vLLM version.

At least one maintainer must approve a pull request.

### Commit messages

Follow [Conventional Commits](https://www.conventionalcommits.org/):

```
feat(meter): read energy from a second exporter
fix(keda): remove the scaler when a run is interrupted
docs: explain how to choose the latency limits
```

Types are `feat`, `fix`, `docs`, `test`, `refactor`, `perf`, `ci` and `chore`.

### Sign-off

Every commit needs a sign-off. With it you confirm the
[Developer Certificate of Origin](https://developercertificate.org/): that you wrote the change or may contribute it.

```bash
git commit -s -m "fix(keda): remove the scaler when a run is interrupted"
```

This adds the line `Signed-off-by: Your Name <your@email.com>`.

## Results from your hardware

Results from other GPUs and models are useful, also when P does not save energy. Open an issue and attach the output of
`energyops-project.py export`. It contains GPU identifiers, Pod and node names and file paths; check it before you
publish it.

## Conduct

This project follows a [code of conduct](CODE_OF_CONDUCT.md).
