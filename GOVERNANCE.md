# Governance

## Decisions

The [maintainers](MAINTAINERS.md) review and merge changes and publish releases. Discussions take place in issues and
pull requests, and everyone can take part.

| Change | What it needs |
| --- | --- |
| Small: documentation, examples, bug fixes | Approval by one maintainer |
| Large: a new group, a new dependency, a new energy source or inference server | An issue first, then approval by two maintainers |
| Incompatible: how energy is counted, how runs are judged, commands, file formats, metric names, the measurement protocol | A written proposal in an issue, open for at least five working days, then approval by two maintainers. The changelog says what it means for older results |

Maintainers look for agreement. If there is none, the majority decides.

If you are not sure which row applies, ask in an issue before you write code.

## Maintainers

A maintainer can nominate anyone who has contributed good work over at least two releases. The majority of the maintainers
decides in a pull request that changes [MAINTAINERS.md](MAINTAINERS.md). A maintainer who was inactive for six months can be
removed in the same way.

## Releases

Versions follow [Semantic Versioning](https://semver.org/). Before 1.0, a minor version can contain incompatible changes; the
[changelog](CHANGELOG.md) names them.

To publish a version, a maintainer updates the changelog and pushes a tag such as `v0.1.0` on `main`. The release workflow then
builds the archives and creates the GitHub release. A tag with a suffix, such as `v0.1.0-beta`, becomes a pre-release.
