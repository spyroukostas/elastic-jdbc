## [1.0.2](https://github.com/spyroukostas/elastic-jdbc/compare/fbd3cdd507ae9f43a93120ca76e01632acaf2376...v1.0.2) (2026-12-17)

### Bug Fixes

* accept setFetchSize as a hint instead of throwing ([0f960aa](https://github.com/spyroukostas/elastic-jdbc/commit/0f960aab9a757b8581a1363dd137b7032fb59d69))
* alias unaliased aggregate in ORDER BY for Elasticsearch SQL ([5478e11](https://github.com/spyroukostas/elastic-jdbc/commit/5478e11f908663a40308c6fee78d8305ef445fda))
* close twice safely, use one I/O thread and report missing metadata ([b51a2e5](https://github.com/spyroukostas/elastic-jdbc/commit/b51a2e53cbe30d430bbbfa3f375f36c9a3eefd62))
* accept a trailing slash in the JDBC URL, and reject URL options, several hosts and credentials ([03db407](https://github.com/spyroukostas/elastic-jdbc/commit/03db407c274c0fc48fa5f08338a4e3e8a172b41b))
* report Elasticsearch errors instead of a generic SQLException ([719d35b](https://github.com/spyroukostas/elastic-jdbc/commit/719d35bbcaed651aceea3c5129bc2ed763032cf6))
* send prepared-statement values as params and keep GROUP BY ([77db760](https://github.com/spyroukostas/elastic-jdbc/commit/77db760d87d259f9977dbf97c6009c8eb5763f6d))
* send SQL as escaped JSON via POST and read responses as UTF-8 ([b31fc85](https://github.com/spyroukostas/elastic-jdbc/commit/b31fc85cd769c644b33b14e0a229629d8196cd4e))

### Features

* follow cursors and return up to 10000 rows ([d19fb07](https://github.com/spyroukostas/elastic-jdbc/commit/d19fb07bb4831908249c526409ba8608c88d0ef7))

## [1.0.1](https://github.com/spyroukostas/elastic-jdbc/compare/5020a017a9197312881127c5882a5f28626db6cb...fbd3cdd507ae9f43a93120ca76e01632acaf2376) (2025-03-21)

Summarised from the commit history; this version was never formally released or tagged.

### Bug Fixes

* release the client when a connection is closed, and close statements that have no result set ([8524a33](https://github.com/spyroukostas/elastic-jdbc/commit/8524a33e9fc87fbf2c9ece96e885c7b23ea6263d))
* accept `setSchema` without applying it, and return 0 from `getNetworkTimeout`, instead of throwing ([8524a33](https://github.com/spyroukostas/elastic-jdbc/commit/8524a33e9fc87fbf2c9ece96e885c7b23ea6263d))
* remove the socket timeout, so long queries are not interrupted ([fbd3cdd](https://github.com/spyroukostas/elastic-jdbc/commit/fbd3cdd507ae9f43a93120ca76e01632acaf2376))

## [1.0.0](https://github.com/spyroukostas/elastic-jdbc/commits/5020a017a9197312881127c5882a5f28626db6cb) (2024-03-11)

Summarised from the commit history; this version was never formally released or tagged.

### Features

* read-only JDBC driver for the Elasticsearch SQL endpoint ([20b4555](https://github.com/spyroukostas/elastic-jdbc/commit/20b45554ac5f5250b9549cc4a89cf20236115801))

### Bug Fixes

* return the last row of a result from `next()` ([a5b3a58](https://github.com/spyroukostas/elastic-jdbc/commit/a5b3a58c026cbc1d7849369a087d802e328836a8))
* return the right column information for an index ([38739ad](https://github.com/spyroukostas/elastic-jdbc/commit/38739adcfb0397a129f8036201781296a043fb48))
* stop returning null for every value after the first null ([1e4fbf7](https://github.com/spyroukostas/elastic-jdbc/commit/1e4fbf7e3d955d4bef3e968bd9601658b6ec2b06))
* make `clearWarnings()` do nothing instead of throwing ([d488e82](https://github.com/spyroukostas/elastic-jdbc/commit/d488e82e6202589d3655cb38d269b4acc1190971))
* log new connections at `FINE` instead of `INFO` ([5020a01](https://github.com/spyroukostas/elastic-jdbc/commit/5020a017a9197312881127c5882a5f28626db6cb))
