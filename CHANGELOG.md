# Changelog

## [0.6.1](https://github.com/qaechi/qaechi-batch/compare/qaechi-batch-v0.6.0...qaechi-batch-v0.6.1) (2026-12-12)


### Bug Fixes

* build the image on Python 3.15.2 again, since pip cannot resolve the dependencies on the 3.16 alpha base ([#29](https://github.com/qaechi/qaechi-batch/issues/29)) ([7abf467](https://github.com/qaechi/qaechi-batch/commit/7abf467c822ca32eeb25386ec8b87d1636515690))

## [0.6.0](https://github.com/qaechi/qaechi-batch/compare/qaechi-batch-v0.5.2...qaechi-batch-v0.6.0) (2026-12-12)


### Features

* follow script links, keep downloads without an extension, and report what changed since the last crawl ([#27](https://github.com/qaechi/qaechi-batch/issues/27)) ([c4e8591](https://github.com/qaechi/qaechi-batch/commit/c4e8591bd5973ee6dad4abd70ee5ab4aa8d33006))

## [0.5.2](https://github.com/qaechi/qaechi-batch/compare/qaechi-batch-v0.5.1...qaechi-batch-v0.5.2) (2026-12-08)


### Bug Fixes

* report spec syntax errors as one line with the line and column instead of a traceback ([#22](https://github.com/qaechi/qaechi-batch/issues/22)) ([a897980](https://github.com/qaechi/qaechi-batch/commit/a897980cc7702189ed9d16f559d7f3218a4b3982))

## [0.5.1](https://github.com/qaechi/qaechi-batch/compare/qaechi-batch-v0.5.0...qaechi-batch-v0.5.1) (2026-12-07)


### Bug Fixes

* **ci:** wait until PyPI serves the release three times in a row before building the image ([#20](https://github.com/qaechi/qaechi-batch/issues/20)) ([5d72afc](https://github.com/qaechi/qaechi-batch/commit/5d72afc6d6dbc1822f08b8103e33d047e64600e5))

## [0.5.0](https://github.com/qaechi/qaechi-batch/compare/qaechi-batch-v0.4.0...qaechi-batch-v0.5.0) (2026-12-07)


### Features

* save linked HWPX files when crawling by default ([#18](https://github.com/qaechi/qaechi-batch/issues/18)) ([d879c46](https://github.com/qaechi/qaechi-batch/commit/d879c469af723cf75407ffa326dbe4398d2de251))

## [0.4.0](https://github.com/qaechi/qaechi-batch/compare/qaechi-batch-v0.3.0...qaechi-batch-v0.4.0) (2026-12-07)


### Features

* add crawl and import-crawl to turn web pages into a manifest ([#16](https://github.com/qaechi/qaechi-batch/issues/16)) ([71085a9](https://github.com/qaechi/qaechi-batch/commit/71085a91a1862eb2e089346d7145f19f0c6c81b6))

## [0.3.0](https://github.com/qaechi/qaechi-batch/compare/qaechi-batch-v0.2.0...qaechi-batch-v0.3.0) (2026-12-05)


### Features

* add JSON logs and log every run status change ([#14](https://github.com/qaechi/qaechi-batch/issues/14)) ([f8c3b04](https://github.com/qaechi/qaechi-batch/commit/f8c3b043af8f22b531fc26f6c4e4a02a7e98aecd))

## [0.2.0](https://github.com/qaechi/qaechi-batch/compare/qaechi-batch-v0.1.0...qaechi-batch-v0.2.0) (2026-12-03)


### Features

* add OTel metrics, a Docker image and a Kafka integration test ([#10](https://github.com/qaechi/qaechi-batch/issues/10)) ([8064fd1](https://github.com/qaechi/qaechi-batch/commit/8064fd11827c9586468db49f60d50b67ad8bdd6b))
* add run reports (JSON, CSV, HTML) and incremental runs ([#9](https://github.com/qaechi/qaechi-batch/issues/9)) ([0da073c](https://github.com/qaechi/qaechi-batch/commit/0da073c51ce5b76f5f10cf9ff31e8bb1b46c68f9))
* add the coordinator HTTP API, qaechi-batch serve, BatchClient a… ([#8](https://github.com/qaechi/qaechi-batch/issues/8)) ([88b3684](https://github.com/qaechi/qaechi-batch/commit/88b3684ac65d786f941ce1487ee6472c1f01ec56))
* store runs in PostgreSQL and publish jobs within an in-flight w… ([#4](https://github.com/qaechi/qaechi-batch/issues/4)) ([6eb063a](https://github.com/qaechi/qaechi-batch/commit/6eb063a5945ba3b56ef2fa0b99d7b980fbf79717))
* track results, retry failures and time-outs, and pause, cancel … ([#6](https://github.com/qaechi/qaechi-batch/issues/6)) ([0e7bc76](https://github.com/qaechi/qaechi-batch/commit/0e7bc76a9a38eb8db92d44c9365182f972c13dae))

## 0.1.0 (2026-12-03)

Tagged on GitHub only; not published to PyPI.


### Features

* read manifests and add qaechi-batch validate ([#2](https://github.com/qaechi/qaechi-batch/issues/2)) ([7562e20](https://github.com/qaechi/qaechi-batch/commit/7562e2066420fb6cf82c81e817c6b311aaa7b0ac))
* store runs in PostgreSQL and publish jobs within an in-flight w… ([#4](https://github.com/qaechi/qaechi-batch/issues/4)) ([6eb063a](https://github.com/qaechi/qaechi-batch/commit/6eb063a5945ba3b56ef2fa0b99d7b980fbf79717))
