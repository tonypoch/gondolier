# Changelog

## [1.2.1](https://github.com/tonypoch/gondolier/compare/v1.2.0...v1.2.1) (2026-12-10)


### Bug Fixes

* **postgres:** drain stale idle connections on network error after failover and add live k3d HA E2E suite ([#15](https://github.com/tonypoch/gondolier/issues/15)) ([f6d6afa](https://github.com/tonypoch/gondolier/commit/f6d6afaf00be72ce94fb481c6e9eeb2ebce1e1cc))

## [1.2.0](https://github.com/tonypoch/gondolier/compare/v1.1.1...v1.2.0) (2026-12-10)


### Features

* **ha:** atomic multi-replica audit hash chain and SQL-native data retention pruning ([#11](https://github.com/tonypoch/gondolier/issues/11)) ([305043c](https://github.com/tonypoch/gondolier/commit/305043ce93f81e0594b44b13c8630dee32ffce95))
* **observability,ui:** add pure-Go OTLP/HTTP distributed tracing and upgrade Piazza UI for multi-cluster, Gateway API & Audit Chain ([#13](https://github.com/tonypoch/gondolier/issues/13)) ([17ee9b6](https://github.com/tonypoch/gondolier/commit/17ee9b6bd1322966098e9cfa64d88ea7afbc6256))


### Documentation

* **security:** add SECURITY.md, OpenSSF Scorecard workflow, README badges, and k3d quickstart ([#14](https://github.com/tonypoch/gondolier/issues/14)) ([6e06fca](https://github.com/tonypoch/gondolier/commit/6e06fca9d841a8d36a84c19e707a97f66e1072f6))

## [1.1.1](https://github.com/tonypoch/gondolier/compare/v1.1.0...v1.1.1) (2026-12-10)


### Bug Fixes

* **perf:** eliminate vaporetto transport leak and dogana O(N^2) audit pruning ([#3](https://github.com/tonypoch/gondolier/issues/3)) ([fb3962e](https://github.com/tonypoch/gondolier/commit/fb3962e9c0f28a10ea8d678f521c70ebca39d735))
* **security:** harden CSP/COOP/CORP/Permissions-Policy headers and add CodeQL/gosec/Trivy/Gitleaks workflow ([32a075e](https://github.com/tonypoch/gondolier/commit/32a075e22c8c00b621ee7a563a33dd5014136c8a))

## [1.1.0](https://github.com/tonypoch/gondolier/compare/gondolier-v1.0.1...gondolier-v1.1.0) (2026-12-09)


### Features

* **archivio:** add pipeline-as-code repo sync and versioned pipeline templates ([7945c5a](https://github.com/tonypoch/gondolier/commit/7945c5a0fe88526d36b170950f8e3816463c0c03))
* **campanile:** add git webhooks, HMAC verification, body limits, and rate limiting ([6fc4da6](https://github.com/tonypoch/gondolier/commit/6fc4da6ec77d28cc5ff064ce96e0435c87e84d1e))
* **campanile:** add Notifier interface with email, telegram, teams, slack, webhook channels and test endpoint ([e6b2af4](https://github.com/tonypoch/gondolier/commit/e6b2af45288266b28f61cf01aa39cdd6d03faa3f))
* **doge,dogana,cli:** render templates, bind expected artifacts, expose routes and CLI ([9549589](https://github.com/tonypoch/gondolier/commit/95495898a0c7cbecaa0f59eccd781846dd23d96f))
* **doge,dogana:** add per-stage logs with SSE streaming, stage events, and notification/history routes ([6a5a7a7](https://github.com/tonypoch/gondolier/commit/6a5a7a75cbd8ab3048e005b064ade4369994539c))
* **fondamenta:** add git trigger, template, repo, and expected artifact models and renderer ([ca64682](https://github.com/tonypoch/gondolier/commit/ca6468270f5e3ae1482ec83f7ca578705824f95f))
* **fondamenta:** add notification channel fields, SMTP/Telegram config, and StageLog model ([dde5fdd](https://github.com/tonypoch/gondolier/commit/dde5fdddb1f4c36e34ec45b90817eb7ccd984d71))
* **piazza:** add SVG execution DAG, live stage logs viewer, revision diff, and notifications tab ([f590579](https://github.com/tonypoch/gondolier/commit/f590579cebcdc58519af47a114de2a6d9125fb72))
* **sre,dx:** enrich Grafana/Prometheus SLOs, add gdl init/doctor, docs, and k3d chaos test ([fecc328](https://github.com/tonypoch/gondolier/commit/fecc3282df35780e9cc26da88a0cf0a3c8b1854b))
* **vaporetto,doge:** add Gateway API HTTPRoute weighted traffic splitting ([078ba30](https://github.com/tonypoch/gondolier/commit/078ba30ed7c8becae100c4a85d222f08fa207da4))
* **vaporetto:** add multi-cluster kubeconfig support, namespace allowlists, and gdl account CLI ([88b23c1](https://github.com/tonypoch/gondolier/commit/88b23c131d42819bc2f9c17c7d5f259b091c55e8))


### Bug Fixes

* **docker:** run apk upgrade in Alpine runtime stage to patch OpenSSL CVEs ([9977329](https://github.com/tonypoch/gondolier/commit/9977329bebfb2816cdb335c7b8788672008f8405))
* **dogana:** auto-refresh JWKS on unknown kid rotation and add live Dex OIDC PKCE E2E ([cdabd41](https://github.com/tonypoch/gondolier/commit/cdabd413b986527a34917760ba6de0aba08709b8))
* **lint:** resolve staticcheck ST1005 and U1000 warnings ([18ef6a9](https://github.com/tonypoch/gondolier/commit/18ef6a929ee20dbd5e20f1dbeac9d14bc271b797))


### Documentation

* add MIT LICENSE, SECURITY.md, and GHCR/OCI badges to README ([f33e4c0](https://github.com/tonypoch/gondolier/commit/f33e4c056132c4bc29c85fbdc629371f8a55960e))
* remove stray merge conflict markers in README and fix spec.image in getting-started ([8d174b1](https://github.com/tonypoch/gondolier/commit/8d174b1437aa4b3e66aa85049bd00e6c141ff38d))
