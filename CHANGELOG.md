# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] - 2027-01-01

### Fixed

- A replica that returns after an interruption registers its names again, also one from just before the interruption.

## [0.2.0] - 2027-01-01

### Added

- `NewRegistryStore` keeps actor names in NATS, so a name belongs to one actor in the whole cluster.
- `WithTTL` sets how long a crashed node keeps its names; the default is 30 seconds.
- `WithCopies(5)` keeps the registry on five servers, so it survives the loss of two; the default is 3.
- `WithAttemptTimeout` and `WithRetryPause` set how `NewRegistryStore` repeats its attempts while the servers start.
- `Cluster.StoreDir` and `Cluster.Server` let three embedded servers or more hold the registry, also after a restart.
- An error of `Serve` names the server's own error, such as a directory without write access.

### Changed

- The module now requires `github.com/bilus/bennu` v0.1.0.

## [0.1.0] - 2026-12-29

### Added

- Initial version.

[Unreleased]: https://github.com/bilus/bennu-nats/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/bilus/bennu-nats/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/bilus/bennu-nats/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/bilus/bennu-nats/releases/tag/v0.1.0
