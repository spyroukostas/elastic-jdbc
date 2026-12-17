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

The driver doesn't register itself, so load its class first, or set it as the driver class of your connection pool:

```java
Class.forName("gr.uoa.di.madgik.elastic.Driver");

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

## Connection URL

```
jdbc:elastic://[http[s]://]host[:port][/path][?verifyHostname=true|false]
```

- The default scheme is `http`, which sends the credentials unencrypted.
- `path` is the one Elasticsearch is served under, for example behind a reverse proxy: `jdbc:elastic://https://example.org/elastic`.
- `verifyHostname` is `true` by default. With `false`, the certificate of an `https` server must still be trusted, but may
  belong to another host.
- Pass the credentials as the `user` and `password` properties; they are rejected in the URL.

## Behaviour

- **Rows:** a result has at most 10000 rows, and a warning is logged when it is cut off. `setMaxRows` lowers or raises the
  limit. All rows are kept in memory.
- **Nulls:** use `IS NULL` and `IS NOT NULL` to filter on missing values. A null value, or the text `"null"`, is sent
  unchanged.
- **Time limit:** the driver waits until Elasticsearch answers.
- **Sorting:** an aggregate without an alias can be used in `ORDER BY`; the driver adds the alias Elasticsearch needs.
- **Logging:** uses `java.util.logging`.

## Limitations

- No transactions, updates, batches, callable statements, generated keys or `DatabaseMetaData`.
- Read columns by index. Lookup by name and the column names in `ResultSetMetaData` are wrong.
- Read columns that can be null, and dates, with `getString` or `getObject(index)`. The primitive getters fail on null, and
  `getDate` and `getTimestamp` can't parse Elasticsearch's dates.

## Building

Requires Java 11 or later.

```bash
mvn clean install                                  # build, test and install locally
mvn test -Dtest=ConnectionUrlTest                  # run one test class
mvn test -Dtest=OrderByAliasLiveIT \
  -Delastic.it.url=jdbc:elastic://localhost:9200   # run the live test
```
