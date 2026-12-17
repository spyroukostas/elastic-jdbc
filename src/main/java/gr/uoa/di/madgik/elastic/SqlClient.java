package gr.uoa.di.madgik.elastic;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import gr.uoa.di.madgik.elastic.sql.SqlResponseResults;
import org.apache.http.ContentTooLongException;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.client.Cancellable;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.ResponseListener;
import org.elasticsearch.client.RestClient;

import javax.net.ssl.SSLException;
import javax.net.ssl.SSLPeerUnverifiedException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.sql.*;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Sends the requests of one JDBC connection to Elasticsearch's SQL endpoint, and turns failures into SQLExceptions. */
final class SqlClient {

    private static final Logger logger = Logger.getLogger(SqlClient.class.getName());
    private static final ObjectMapper MAPPER = new ObjectMapper();
    /** Reads integers as Long even when they fit in an Integer, so a column's Java type doesn't vary by row. */
    private static final ObjectMapper RESPONSE_MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.USE_LONG_FOR_INTS, true)
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private static final int CLOSE_TIMEOUT_SECONDS = 5;

    private final SharedRestClient shared;
    private final Set<CompletableFuture<Response>> pending = ConcurrentHashMap.newKeySet();
    private volatile boolean closed;

    SqlClient(ConnectionUrl url, String username, String password) throws GeneralSecurityException {
        this.shared = SharedRestClient.acquire(url, username, password);
    }

    RestClient getRestClient() {
        return shared.get();
    }

    boolean isClosed() {
        return closed;
    }

    /** Ends the requests that are still waiting. Closing twice does nothing. */
    void close() throws IOException {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
        }
        for (CompletableFuture<Response> response : pending) {
            response.completeExceptionally(connectionClosed());
        }
        shared.release();
    }

    private static IOException connectionClosed() {
        return new IOException("The connection has been closed");
    }

    /** Whether Elasticsearch runs a trivial query before the deadline. */
    boolean isReachable(Deadline deadline) {
        try {
            fetchPage(MAPPER.createObjectNode().put("query", "SELECT 1"), "SELECT 1", deadline);
            return true;
        } catch (SQLException | RuntimeException e) {
            logger.log(Level.FINE, "The connection is not valid", e);
            return false;
        }
    }

    /** Waits for the answer, unless the deadline passes or {@link #close()} is called first. */
    private Response send(Request request, Deadline deadline) throws IOException, TimeoutException, InterruptedException {
        CompletableFuture<Response> response = new CompletableFuture<>();
        pending.add(response);
        Cancellable sent = null;
        boolean answered = false;
        try {
            // Checked after adding the request to the pending ones, so a concurrent close() can't miss it.
            if (closed) {
                throw connectionClosed();
            }
            sent = shared.get().performRequestAsync(request, new ResponseListener() {
                @Override
                public void onSuccess(Response success) {
                    response.complete(success);
                }

                @Override
                public void onFailure(Exception failure) {
                    response.completeExceptionally(failure);
                }
            });
            Response result = response.get(deadline.remainingNanos(), TimeUnit.NANOSECONDS);
            answered = true;
            return result;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException) {
                throw (IOException) cause;
            }
            throw new IOException(cause.toString(), cause);
        } catch (CancellationException e) {
            throw new IOException("The HTTP client has stopped", e);
        } finally {
            pending.remove(response);
            if (!answered && sent != null) {
                sent.cancel();
            }
        }
    }

    /**
     * Sends a query, or the cursor of its next page.
     *
     * @param sql the query shown in errors
     */
    SqlResponseResults fetchPage(ObjectNode body, String sql, Deadline deadline) throws SQLException {
        try {
            return parse(send(post("/_sql", body), deadline));
        } catch (ResponseException e) {
            logger.log(Level.FINE, "Elasticsearch rejected: " + sql, e);
            throw toSqlException(e, sql);
        } catch (TimeoutException e) {
            throw new SQLTimeoutException("No answer within the query timeout; SQL: " + sql, "HYT00", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new SQLException("Interrupted while waiting for Elasticsearch; SQL: " + sql, "57014", e);
        } catch (IOException | RuntimeException e) {
            logger.log(Level.FINE, "Elasticsearch request failed: " + sql, e);
            if (isClosed()) {
                throw new SQLNonTransientConnectionException("The connection has been closed; SQL: " + sql, "08003", e);
            }
            if (e instanceof RuntimeException) {
                throw (RuntimeException) e;
            }
            ContentTooLongException tooLong = findCause(e, ContentTooLongException.class);
            if (tooLong != null) {
                throw new SQLNonTransientException("The response of Elasticsearch is too large: " + tooLong.getMessage()
                    + "; SQL: " + sql, e);
            }
            SSLException tlsFailure = findCause(e, SSLException.class);
            if (tlsFailure != null) {
                String hint = tlsFailure instanceof SSLPeerUnverifiedException
                    ? ". If the server is trusted, the URL option " + ConnectionUrl.VERIFY_HOSTNAME + "=false skips this check" : "";
                throw new SQLNonTransientConnectionException("Could not establish a secure connection to Elasticsearch: "
                    + tlsFailure.getMessage() + hint + "; SQL: " + sql, "08001", e);
            }
            throw new SQLTransientConnectionException("Could not reach Elasticsearch: " + e + "; SQL: " + sql, "08001", e);
        }
    }

    /** Reads one page of results. Only the first page of a query has columns. */
    private static SqlResponseResults parse(Response response) throws SQLException {
        // Jackson detects the encoding from the bytes, independently of the platform's default charset.
        SqlResponseResults results;
        try (InputStream content = response.getEntity().getContent()) {
            results = RESPONSE_MAPPER.readValue(content, SqlResponseResults.class);
        } catch (Exception e) {
            logger.severe(e.getMessage());
            throw new SQLException("failed to parse response", e);
        }
        if (results == null || results.getRows() == null) {
            throw notAnSqlResult();
        }
        return results;
    }

    static SQLException notAnSqlResult() {
        return new SQLException("The response is not an Elasticsearch SQL result; check the host and path in the URL");
    }

    /** The first exception of the given type in the chain of causes, or null. */
    private static <T extends Throwable> T findCause(Throwable e, Class<T> type) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return type.cast(cause);
            }
        }
        return null;
    }

    /** Frees what the server keeps for the cursor. It expires by itself if this fails. */
    void closeCursor(String cursor) {
        Request request = post("/_sql/close", MAPPER.createObjectNode().put("cursor", cursor));
        try {
            send(request, Deadline.inSeconds(CLOSE_TIMEOUT_SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | TimeoutException | RuntimeException e) {
            logger.log(Level.FINE, "Could not close the cursor", e);
        }
    }

    private static Request post(String endpoint, ObjectNode body) {
        Request request = new Request("POST", endpoint);
        request.addParameter("format", "json");
        request.setJsonEntity(body.toString());
        return request;
    }

    /**
     * Turns an Elasticsearch error response into an SQLException carrying the error type and reason:
     * 400 is a syntax/verification error, 401/403 an authorization error. A query that ran out of time is reported by
     * Elasticsearch as a shard failure with the reason "Time exceeded". 429 and 503 mean it is
     * overloaded, out of memory or not ready.
     */
    static SQLException toSqlException(ResponseException e, String sql) {
        Response response = e.getResponse();
        int status = response.getStatusLine().getStatusCode();
        String body = "";
        try {
            if (response.getEntity() != null) {
                body = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
            }
        } catch (IOException | RuntimeException ignored) {
            // the status code alone still identifies the failure
        }

        String detail = body;
        boolean timedOut = false;
        try {
            JsonNode error = MAPPER.readTree(body).path("error");
            if (error.isObject()) {
                for (JsonNode cause : error.path("root_cause")) {
                    timedOut |= "Time exceeded".equals(cause.path("reason").asText());
                }
                JsonNode source = error.hasNonNull("reason") ? error : error.path("root_cause").path(0);
                if (source.hasNonNull("reason")) {
                    detail = source.path("type").asText("error") + ": " + source.path("reason").asText();
                }
            } else if (error.isTextual()) {
                detail = error.asText();
            }
        } catch (IOException | RuntimeException ignored) {
            // not JSON: keep the raw body
        }

        if (timedOut) {
            return new SQLTimeoutException("Elasticsearch stopped the query: a search took longer than the server's time limit; SQL: " + sql,
                "HYT00", status, e);
        }
        String message = "Elasticsearch rejected the query (HTTP " + status + "): " + detail + "; SQL: " + sql;
        if (status == 400) {
            return new SQLSyntaxErrorException(message, "42000", e);
        }
        if (status == 401 || status == 403) {
            return new SQLInvalidAuthorizationSpecException(message, "28000", e);
        }
        if (status == 429 || status == 503) {
            return new SQLTransientException(message, null, status, e);
        }
        return new SQLException(message, null, status, e);
    }
}
