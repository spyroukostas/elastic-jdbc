## [2.0.0](https://github.com/spyroukostas/elastic-jdbc/compare/v1.0.2...2.0.0) (2026-12-17)

### ⚠ BREAKING CHANGES

* `https` connections fail when the certificate doesn't cover the host in the URL, such as an IP address or an internal alias. Fix the certificate, or add `?verifyHostname=false` to the URL. Connections over `http` are not affected.
* `= ?` and `!= ?` are no longer turned into `IS NULL` and `IS NOT NULL` when the value is null or the text `"null"`. Write `IS NULL` or `IS NOT NULL` in the query. Without this change, filters like `!= "null"` no longer hide missing values, and no error is reported.
* unsupported methods throw `SQLFeatureNotSupportedException` instead of the unchecked `UnsupportedOperationException`.
* `isValid` sends `SELECT 1` to the server; before, it returned true for any open connection. Connection pools call it before handing out an idle connection, so their connection timeout should be longer than their validation timeout.
* `getColumnName` and `getColumnLabel` of `ResultSetMetaData` return the name of the column instead of its type, which is still available from `getColumnTypeName`.
* connecting with a user but no password, or a password but no user, fails. Before, the driver connected without a login. Set both or neither; an empty value counts as not set.
* for classes that extend `JdbcStatement`: the field `client` is removed, and `connection` is a `JdbcConnection`.

### Features

* verify the TLS hostname by default; TLS failures are no longer reported as transient ([0bc3e1f](https://github.com/spyroukostas/elastic-jdbc/commit/0bc3e1fb2ffa74611b0d7b3dc8d256ca613825df))
* send null and the text "null" unchanged ([06ead5b](https://github.com/spyroukostas/elastic-jdbc/commit/06ead5ba81e3b006c5351aaadf19e4e60c5134e3))
* honour `setMaxRows` above 10000, which was silently capped before; all rows are kept in memory ([1c28171](https://github.com/spyroukostas/elastic-jdbc/commit/1c28171011416d623e4de8fe647e6b3d40d33c88))
* accept a path in the JDBC URL, for Elasticsearch behind a reverse proxy ([8952d9b](https://github.com/spyroukostas/elastic-jdbc/commit/8952d9b329af5bfde1de2a773df22cc041f32f7c))
* register the driver automatically ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* share one HTTP client between open connections with the same URL and credentials ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* limit the waiting time of a query with `setQueryTimeout` ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* check the server in `isValid` ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* report column types and classes in `ResultSetMetaData`, and read dates as `java.time` types ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* publish a sources jar, and add the notices for the H2 and PostgreSQL code to the jar ([71a39cc](https://github.com/spyroukostas/elastic-jdbc/commit/71a39cce2411389e3268547a77d5f6ea75709fdb))

### Bug Fixes

* make `setAutoCommit(true)` and `prepareStatement(sql, type, concurrency)` work, and close statements that have an open result set ([d85bb50](https://github.com/spyroukostas/elastic-jdbc/commit/d85bb5067be868799945b3c150703d9b32e099fc))
* return null from `PreparedStatement.getMetaData` before the query has run, instead of failing ([d85bb50](https://github.com/spyroukostas/elastic-jdbc/commit/d85bb5067be868799945b3c150703d9b32e099fc))
* report `HOLD_CURSORS_OVER_COMMIT` as the holdability of statements ([d85bb50](https://github.com/spyroukostas/elastic-jdbc/commit/d85bb5067be868799945b3c150703d9b32e099fc))
* throw an `SQLException` (08003) for queries on a closed connection, and report responses that are too large ([d85bb50](https://github.com/spyroukostas/elastic-jdbc/commit/d85bb5067be868799945b3c150703d9b32e099fc))
* stop following redirects, and send the credentials only to the configured host ([749729d](https://github.com/spyroukostas/elastic-jdbc/commit/749729d7cf591918cdffed0bc76ecfa020166cd7))
* remove a semicolon at the end of the SQL also when spaces follow it, and for plain statements ([2f62d51](https://github.com/spyroukostas/elastic-jdbc/commit/2f62d517aad30cb5bcc3c32dec7409b740910533))
* report a user without a password, or a password without a user, instead of connecting without a login ([86e3b0a](https://github.com/spyroukostas/elastic-jdbc/commit/86e3b0a89e3cccc0e08c98705a12ae6f1c27acb6))
* send no login when the user and password are empty ([06cc037](https://github.com/spyroukostas/elastic-jdbc/commit/06cc037347f3565537b5167999c44d9f2eaeb238))
* store the values of `setClientInfo` instead of rejecting almost all of them ([86e3b0a](https://github.com/spyroukostas/elastic-jdbc/commit/86e3b0a89e3cccc0e08c98705a12ae6f1c27acb6))
* log connection messages as `gr.uoa.di.madgik.elastic.JdbcConnection` instead of `gr.madgeek.elastic.Driver` ([86e3b0a](https://github.com/spyroukostas/elastic-jdbc/commit/86e3b0a89e3cccc0e08c98705a12ae6f1c27acb6))
* report JSON that isn't an SQL result ([749729d](https://github.com/spyroukostas/elastic-jdbc/commit/749729d7cf591918cdffed0bc76ecfa020166cd7))
* end a query that is still connecting when its connection is closed; it was stuck forever ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* find columns by name ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* return 0 or false for null from the primitive getters, and read Elasticsearch's dates with `getDate`, `getTime` and `getTimestamp` ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* throw an `SQLException` for values that can't be converted, when a URL is malformed, and when there is no current row ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* accept hints such as `setPoolable`, and report HTTP 503 as a transient error ([248de5e](https://github.com/spyroukostas/elastic-jdbc/commit/248de5e2881baf39daa74bf809c6aedea0c991de))
* sort by the right column when the expression in `ORDER BY` is only a part of a selected one, and recognise quoted aliases and aliases without `AS` ([21119ae](https://github.com/spyroukostas/elastic-jdbc/commit/21119aed7eb973e60a891fa45d386c76cd8d5739))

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
