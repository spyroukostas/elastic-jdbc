# elastic-jdbc

A read-only JDBC driver for Elasticsearch. It sends queries to the SQL REST endpoint (`/_sql`), which is available with the
free Basic license.

## Usage

```xml
<dependency>
    <groupId>gr.uoa.di.madgik</groupId>
    <artifactId>elastic-jdbc</artifactId>
    <version>2.0.0</version>
</dependency>
```

```java
try (Connection connection = DriverManager.getConnection("jdbc:elastic://localhost:9200", "user", "password");
     PreparedStatement statement = connection.prepareStatement("SELECT name FROM books WHERE author = ?")) {
    statement.setString(1, "Example O'Author");
    try (ResultSet rs = statement.executeQuery()) {
        while (rs.next()) {
            System.out.println(rs.getString(1));
        }
    }
}
```

The driver registers itself. Where a class name is needed, it is `gr.uoa.di.madgik.elastic.Driver`.

## Connection URL

```
jdbc:elastic://[http[s]://]host[:port][/path][?verifyHostname=true|false]
```

- The default scheme is `http`, which sends the credentials unencrypted.
- `path` is the one Elasticsearch is served under, for example behind a reverse proxy: `jdbc:elastic://https://example.org/elastic`.
- `verifyHostname` is `true` by default. With `false`, the certificate of an `https` server must still be trusted, but may
  belong to another host.
- Pass the credentials as the `user` and `password` properties; they are rejected in the URL. Leave out both
  if Elasticsearch doesn't require a login; setting only one is an error. An empty value counts as not set.

## Behaviour

- **Rows:** a result has at most 10000 rows, and a warning is logged when it is cut off. `setMaxRows` lowers or raises the
  limit. All rows are kept in memory.
- **Nulls:** use `IS NULL` and `IS NOT NULL` to filter on missing values. A null value, or the text `"null"`, is sent
  unchanged.
- **Dates:** `getDate` and `getTime` read dates in UTC. `getTimestamp` returns the exact instant. `getString` and
  `getObject(index)` return the text sent by Elasticsearch, and `getObject(index, type)` also accepts `java.time` types.
- **Time limit:** the driver waits until Elasticsearch answers, unless `setQueryTimeout` is used. After a timeout,
  Elasticsearch may keep working on the query for a while.
- **Connections:** open connections with the same URL and credentials share one HTTP client. Opening a connection doesn't
  contact the server; `isValid` sends `SELECT 1`.
- **Sorting:** an aggregate without an alias can be used in `ORDER BY`; the driver adds the alias Elasticsearch needs. The aggregate must also be
  a whole item of the `SELECT` list, written the same way.
- **Logging:** uses `java.util.logging`.

## Limitations

- No transactions, updates, batches, callable statements, generated keys, `Statement.cancel` or `DatabaseMetaData`. Unsupported
  methods throw `SQLFeatureNotSupportedException`.

## Building

Requires Java 11 or later.

```bash
mvn clean install                                  # build, test and install locally
mvn test -Dtest=ConnectionUrlTest                  # run one test class
mvn test -Dtest=OrderByAliasLiveIT \
  -Delastic.it.url=jdbc:elastic://localhost:9200   # run the live test
```
