/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hoglake.rest;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableSet;
import io.airlift.log.Logger;
import io.trino.spi.StandardErrorCode;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.ViewNotFoundException;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CATALOG_NOT_FOUND;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_CATALOG_UNAVAILABLE;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE;
import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_SNAPSHOT_EXPIRED;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.stream.Collectors.joining;

/**
 * Minimal REST client for the hoglake control plane (/v1). Metadata
 * only: the connector reads parquet itself; the catalog service never
 * serves data.
 *
 * <p>Error taxonomy (see {@link io.trino.plugin.hoglake.HoglakeErrorCode}):
 * network/5xx failures are EXTERNAL, 410 is the typed snapshot-expired
 * signal, 404s become the engine's typed not-found exceptions at the
 * call sites, and malformed bodies are coded — nothing escapes without
 * a Trino error code.
 */
public class HoglakeClient
        implements Closeable
{
    private static final Logger log = Logger.get(HoglakeClient.class);

    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofMinutes(2);

    /**
     * How long a catalog's refusal of a scan {@code include} value is
     * trusted before planning asks for it again, so an upgraded catalog is
     * picked up without a restart.
     */
    @VisibleForTesting
    public static final Duration REJECTED_INCLUDE_RETENTION = Duration.ofMinutes(10);

    private static final String COLUMN_STATS = "column_stats";
    private static final String SPLIT_OFFSETS = "split_offsets";
    public static final int MAX_PINNED_STATS_FIELDS = 256;
    private static final String COLUMN_STATS_CAP_EXCEEDED = "column_stats_cap_exceeded";
    private static final String COLUMN_STATS_CAP_DETAIL_PREFIX = "column_stats would carry";
    private static final String INVALID_SCOPED_SCAN_QUERY = "invalid scoped scan query";

    // The detail of the catalog's 422 for an include value it does not
    // know (Routes.parseScanIncludes), e.g.
    // "include: unknown value(s) 'split_offsets'; supported: column_stats".
    private static final String UNKNOWN_INCLUDE_PREFIX = "include: unknown value(s) ";
    private static final String UNKNOWN_INCLUDE_SUFFIX = "; supported:";
    private static final Pattern QUOTED_VALUE = Pattern.compile("'([^']*)'");

    /**
     * Sent on every request. Hoglake counts auth outcomes per client class read
     * from this header, and its enforce flip is gated on this class reaching
     * zero refusals, so it must stay recognisable: the class is the prefix.
     */
    public static final String USER_AGENT = "trino-hoglake/1";

    /**
     * Names each request in Hoglake's access log: the query id and a random suffix.
     * A request and its retries carry one id.
     */
    public static final String REQUEST_ID_HEADER = "X-Request-Id";
    // The ids Hoglake accepts; it replaces any other with one of its own
    private static final Pattern REQUEST_ID = Pattern.compile("[A-Za-z0-9._-]{1,128}");
    // How often a request that is safe to repeat is sent again after a 429 or 503
    private static final int BUSY_RETRIES = 3;

    /**
     * The path prefix of Hoglake's local-only read routes. On these routes Hoglake reads
     * only its own bound local namespace, table, or pinned scan and never relays to a
     * remote schema. A server that predates the routes has no route under this prefix,
     * so it cannot match the request to an ordinary, federated route.
     */
    public static final String LOCAL_ONLY_PREFIX = "/v1/local-only";

    /**
     * The response marker of the local-only routes. Hoglake sends it on each answer to a
     * well-formed local-only request. A server that predates the routes does not, so a
     * local-only client refuses every answer without it, a 404 included.
     */
    public static final String LOCAL_ONLY_MARKER = "X-Hoglake-Local-Only";
    private static final String LOCAL_ONLY_MARKER_VALUE = "true";
    private static final int MAX_ERROR_BODY_BYTES = 64 * 1024;
    private static final ObjectMapper DEFAULT_MAPPER = new ObjectMapper()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private final HttpClient httpClient;
    private final HoglakeTokenSource tokenSource;
    private final String baseUri;
    private final String catalog;
    private final Duration requestTimeout;
    private final Ticker ticker;
    private final ScanIncludeCapabilities scanIncludeCapabilities;
    private final RouteGuard routeGuard;
    private final boolean localOnly;
    private final boolean ownsHttpClient;
    private final Optional<String> queryId;
    // With caller exchange, each session's requests carry a token exchanged for its user
    private final Optional<HoglakeCallerTokenExchange> callerTokenExchange;

    public HoglakeClient(String baseUri, String catalog)
    {
        this(baseUri, catalog, DEFAULT_REQUEST_TIMEOUT);
    }

    public HoglakeClient(String baseUri, String catalog, Duration requestTimeout)
    {
        this(baseUri, catalog, requestTimeout, Ticker.systemTicker());
    }

    @VisibleForTesting
    public HoglakeClient(String baseUri, String catalog, Duration requestTimeout, Ticker ticker)
    {
        this(baseUri, catalog, requestTimeout, ticker, HoglakeTokenSource.NONE);
    }

    public HoglakeClient(String baseUri, String catalog, Duration requestTimeout, HoglakeTokenSource tokenSource)
    {
        this(baseUri, catalog, requestTimeout, Ticker.systemTicker(), tokenSource);
    }

    /**
     * The catalog's client. With {@code callerTokenExchange}, {@link #forSession} gives each
     * session a client that sends a token exchanged for the session's user, and
     * {@code tokenSource} serves only the requests that belong to no session.
     */
    public HoglakeClient(String baseUri, String catalog, Duration requestTimeout, HoglakeTokenSource tokenSource, Optional<HoglakeCallerTokenExchange> callerTokenExchange)
    {
        this(baseUri, catalog, requestTimeout, Ticker.systemTicker(), tokenSource, callerTokenExchange);
    }

    @VisibleForTesting
    public HoglakeClient(String baseUri, String catalog, Duration requestTimeout, Ticker ticker, HoglakeTokenSource tokenSource)
    {
        this(baseUri, catalog, requestTimeout, ticker, tokenSource, Optional.empty());
    }

    private HoglakeClient(String baseUri, String catalog, Duration requestTimeout, Ticker ticker, HoglakeTokenSource tokenSource, Optional<HoglakeCallerTokenExchange> callerTokenExchange)
    {
        // Fail at construction (catalog registration), not per query.
        this.baseUri = validateBaseUri(requireNonNull(baseUri, "baseUri is null")).toString();
        this.catalog = requireNonNull(catalog, "catalog is null");
        this.requestTimeout = requireNonNull(requestTimeout, "requestTimeout is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.scanIncludeCapabilities = new ScanIncludeCapabilities(this.catalog, this.ticker);
        this.tokenSource = requireNonNull(tokenSource, "tokenSource is null");
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();
        this.ownsHttpClient = true;
        this.routeGuard = RouteGuard.ALLOW_ALL;
        this.localOnly = false;
        this.queryId = Optional.empty();
        this.callerTokenExchange = requireNonNull(callerTokenExchange, "callerTokenExchange is null");
    }

    /**
     * A client for one caller of a shared catalog: it borrows the connector's HTTP
     * client, sends the caller's own token, and sends only the requests the guard
     * allows. Closing it leaves the borrowed HTTP client open.
     */
    public HoglakeClient(String baseUri, String catalog, Duration requestTimeout, HoglakeTokenSource tokenSource, HttpClient httpClient, RouteGuard routeGuard)
    {
        this(baseUri, catalog, requestTimeout, tokenSource, httpClient, routeGuard, false);
    }

    public HoglakeClient(
            String baseUri,
            String catalog,
            Duration requestTimeout,
            HoglakeTokenSource tokenSource,
            HttpClient httpClient,
            RouteGuard routeGuard,
            ScanIncludeCapabilities scanIncludeCapabilities)
    {
        this(baseUri, catalog, requestTimeout, tokenSource, httpClient, routeGuard, false, scanIncludeCapabilities);
    }

    /**
     * A per-caller client as above. With {@code localOnly}, every catalog request goes to
     * Hoglake's local-only routes ({@value #LOCAL_ONLY_PREFIX}), never to an ordinary route,
     * and every answer must carry {@value #LOCAL_ONLY_MARKER} or the request fails.
     */
    public HoglakeClient(String baseUri, String catalog, Duration requestTimeout, HoglakeTokenSource tokenSource, HttpClient httpClient, RouteGuard routeGuard, boolean localOnly)
    {
        this(baseUri, catalog, requestTimeout, tokenSource, httpClient, routeGuard, localOnly, new ScanIncludeCapabilities(catalog));
    }

    public HoglakeClient(
            String baseUri,
            String catalog,
            Duration requestTimeout,
            HoglakeTokenSource tokenSource,
            HttpClient httpClient,
            RouteGuard routeGuard,
            boolean localOnly,
            ScanIncludeCapabilities scanIncludeCapabilities)
    {
        this.baseUri = validateBaseUri(requireNonNull(baseUri, "baseUri is null")).toString();
        this.catalog = requireNonNull(catalog, "catalog is null");
        this.requestTimeout = requireNonNull(requestTimeout, "requestTimeout is null");
        this.ticker = Ticker.systemTicker();
        this.scanIncludeCapabilities = requireNonNull(scanIncludeCapabilities, "scanIncludeCapabilities is null");
        this.tokenSource = requireNonNull(tokenSource, "tokenSource is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.ownsHttpClient = false;
        this.routeGuard = requireNonNull(routeGuard, "routeGuard is null");
        this.localOnly = localOnly;
        this.queryId = Optional.empty();
        this.callerTokenExchange = Optional.empty();
    }

    private HoglakeClient(HoglakeClient client, Optional<String> queryId, HoglakeTokenSource tokenSource)
    {
        this.scanIncludeCapabilities = client.scanIncludeCapabilities;
        this.baseUri = client.baseUri;
        this.catalog = client.catalog;
        this.requestTimeout = client.requestTimeout;
        this.ticker = client.ticker;
        this.tokenSource = requireNonNull(tokenSource, "tokenSource is null");
        this.httpClient = client.httpClient;
        this.ownsHttpClient = false;
        this.routeGuard = client.routeGuard;
        this.localOnly = client.localOnly;
        this.queryId = requireNonNull(queryId, "queryId is null");
        this.callerTokenExchange = client.callerTokenExchange;
    }

    /**
     * This client for one query: every request it sends carries the query's id in
     * {@value #REQUEST_ID_HEADER}. It shares everything else with this client, and
     * closing it closes nothing.
     */
    public HoglakeClient forQuery(String queryId)
    {
        return new HoglakeClient(this, Optional.of(requireNonNull(queryId, "queryId is null")), tokenSource);
    }

    /**
     * This client sending the tokens of {@code tokenSource}. It shares everything else
     * with this client, and closing it closes nothing.
     */
    public HoglakeClient withTokenSource(HoglakeTokenSource tokenSource)
    {
        return new HoglakeClient(this, queryId, tokenSource);
    }

    /**
     * Whether this catalog acts as each query's user ({@code hoglake.auth.caller-exchange-uri}).
     */
    public boolean actsAsCaller()
    {
        return callerTokenExchange.isPresent();
    }

    /**
     * This client for the session's query, as {@link #forQuery}. In a catalog that
     * exchanges its callers' tokens, it also sends the session user's own Hoglake
     * token, and refuses every request when the session carries no access token.
     */
    public HoglakeClient forSession(ConnectorSession session)
    {
        HoglakeClient client = forQuery(session.getQueryId());
        if (callerTokenExchange.isEmpty()) {
            return client;
        }
        return client.withTokenSource(callerTokenExchange.get().forCaller(session.getIdentity().getExtraCredentials()));
    }

    /**
     * The id of a new request: the query id and a random suffix, or a random id when
     * there is no query or the result is not an id Hoglake accepts.
     */
    public static String requestId(Optional<String> queryId)
    {
        String id = queryId.map(query -> query + "." + Long.toUnsignedString(ThreadLocalRandom.current().nextLong(), 36)).orElse("");
        if (REQUEST_ID.matcher(id).matches()) {
            return id;
        }
        return UUID.randomUUID().toString();
    }

    /**
     * Decides, before anything is sent, whether a request may leave this client.
     * It throws to refuse.
     */
    @FunctionalInterface
    public interface RouteGuard
    {
        RouteGuard ALLOW_ALL = (_, _) -> {};

        void check(String method, URI uri);
    }

    /**
     * Validates a control-plane base URI: parseable, http(s) scheme, a
     * real host (a malformed port like "http://h:notaport" parses to a
     * null host and is rejected here instead of exploding at
     * request-build time on the first query). Trailing slashes are
     * collapsed.
     */
    public static URI validateBaseUri(String uri)
    {
        String trimmed = uri.replaceAll("/+$", "");
        URI parsed;
        try {
            parsed = new URI(trimmed);
        }
        catch (URISyntaxException e) {
            throw new IllegalArgumentException(
                    "Invalid hoglake.uri '" + uri + "': " + e.getMessage(), e);
        }
        String scheme = parsed.getScheme();
        if (!"http".equals(scheme) && !"https".equals(scheme)) {
            throw new IllegalArgumentException(
                    "Invalid hoglake.uri '" + uri + "': scheme must be http or https");
        }
        if (parsed.getHost() == null) {
            throw new IllegalArgumentException(
                    "Invalid hoglake.uri '" + uri + "': missing or unparseable host/port");
        }
        return parsed;
    }

    /**
     * Catalog identity + head snapshot: the query's snapshot pin source.
     */
    public HoglakeDtos.Catalog getCatalog()
    {
        return get(catalogPath(""), new TypeReference<HoglakeDtos.Catalog>() {})
                .orElseThrow(this::catalogNotFound);
    }

    public List<HoglakeDtos.Namespace> listLocalNamespaces()
    {
        List<HoglakeDtos.Namespace> all = new ArrayList<>();
        String after = null;
        for (int page = 0; page < 1000; page++) {
            String path = after == null
                    ? catalogPath("/namespaces")
                    : catalogPath("/namespaces?after=" + encode(after));
            HoglakeDtos.LocalNamespaceList response = get(path, new TypeReference<HoglakeDtos.LocalNamespaceList>() {})
                    .orElseThrow(this::catalogNotFound);
            if (response.namespaces() != null) {
                all.addAll(response.namespaces());
            }
            String nextAfter = response.nextAfter();
            if (nextAfter == null || nextAfter.isEmpty()) {
                return List.copyOf(all);
            }
            if (after != null && nextAfter.compareTo(after) <= 0) {
                throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake pagination cursor");
            }
            after = nextAfter;
        }
        throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Hoglake namespace pagination exceeded limit");
    }

    public List<HoglakeDtos.TableSummary> listLocalTables(String namespace)
    {
        List<HoglakeDtos.TableSummary> all = new ArrayList<>();
        String after = null;
        for (int page = 0; page < 1000; page++) {
            String suffix = after == null ? "/tables" : "/tables?after=" + encode(after);
            Optional<HoglakeDtos.LocalTableList> maybe = get(namespacePath(namespace, suffix), new TypeReference<HoglakeDtos.LocalTableList>() {});
            if (maybe.isEmpty()) {
                return List.of();
            }
            HoglakeDtos.LocalTableList response = maybe.get();
            if (response.tables() != null) {
                all.addAll(response.tables());
            }
            String nextAfter = response.nextAfter();
            if (nextAfter == null || nextAfter.isEmpty()) {
                return List.copyOf(all);
            }
            if (after != null && nextAfter.compareTo(after) <= 0) {
                throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake pagination cursor");
            }
            after = nextAfter;
        }
        throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Hoglake table pagination exceeded limit");
    }

    public HoglakeDtos.LocalNamespaceMutation createLocalNamespace(String name)
    {
        HoglakeDtos.LocalNamespaceMutation result = post(
                catalogPath("/namespaces"),
                Map.of("name", name),
                new TypeReference<HoglakeDtos.LocalNamespaceMutation>() {});
        if (result == null || !name.equals(result.name()) || result.namespaceId() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake namespace response; outcome may be unknown");
        }
        return result;
    }

    public void dropLocalNamespace(String name, long namespaceId)
    {
        HoglakeDtos.LocalNamespaceDrop result = write(
                "DELETE",
                namespacePath(name, "?namespace_id=" + namespaceId),
                null,
                new TypeReference<HoglakeDtos.LocalNamespaceDrop>() {});
        if (result == null || result.droppedSnapshot() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake drop namespace response; outcome may be unknown");
        }
    }

    public HoglakeDtos.Table createLocalTable(String namespace, String table, List<HoglakeDtos.ColumnDefinition> columns)
    {
        return createLocalTable(namespace, table, columns, false, null, List.of());
    }

    public HoglakeDtos.Table createLocalTable(
            String namespace,
            String table,
            List<HoglakeDtos.ColumnDefinition> columns,
            boolean replace,
            String expectedTableUuid,
            List<HoglakeDtos.LocalAddFile> addFiles)
    {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", table);
        body.put("columns", columns);
        if (replace) {
            body.put("replace", true);
        }
        if (expectedTableUuid != null && !expectedTableUuid.isBlank()) {
            body.put("expected_table_uuid", expectedTableUuid);
        }
        if (addFiles != null && !addFiles.isEmpty()) {
            body.put("add_files", addFiles);
        }
        HoglakeDtos.Table result;
        try {
            result = post(
                    namespacePath(namespace, "/tables"),
                    body,
                    new TypeReference<HoglakeDtos.Table>() {});
        }
        catch (TrinoException e) {
            if (!replace && StandardErrorCode.TRANSACTION_CONFLICT.toErrorCode().equals(e.getErrorCode())) {
                throw new TrinoException(StandardErrorCode.ALREADY_EXISTS, "Hoglake table already exists");
            }
            throw e;
        }
        if (result == null || !table.equals(result.name()) || result.tableUuid() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake create table response; outcome may be unknown");
        }
        return result;
    }

    public HoglakeDtos.Table alterLocalTable(String namespace, String table, Map<String, Object> body)
    {
        HoglakeDtos.Table result = post(
                tablePath(namespace, table, "/alter"),
                body,
                new TypeReference<HoglakeDtos.Table>() {});
        if (result == null || result.tableUuid() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake alter table response; outcome may be unknown");
        }
        return result;
    }

    public HoglakeDtos.LocalTruncateResponse truncateLocalTable(String namespace, String table, String tableUuid)
    {
        HoglakeDtos.LocalTruncateResponse result = post(
                tablePath(namespace, table, "/truncate"),
                Map.of("table_uuid", tableUuid),
                new TypeReference<HoglakeDtos.LocalTruncateResponse>() {});
        if (result == null || result.snapshotId() == null || !tableUuid.equals(result.tableUuid())) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake truncate table response; outcome may be unknown");
        }
        return result;
    }

    public List<HoglakeDtos.View> listViews(String namespace)
    {
        return get(namespacePath(namespace, "/views"), new TypeReference<List<HoglakeDtos.View>>() {})
                .orElse(List.of());
    }

    public Optional<HoglakeDtos.View> getView(String namespace, String view)
    {
        return get(viewPath(namespace, view, ""), new TypeReference<HoglakeDtos.View>() {});
    }

    public HoglakeDtos.View createView(
            String namespace,
            String name,
            String dialect,
            String sql,
            boolean replace,
            String expectedViewUuid,
            String expectedDialect,
            HoglakeDtos.OperationMetadata operationMetadata)
    {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("dialect", dialect);
        body.put("sql", sql);
        if (replace) {
            body.put("replace", true);
            if (expectedViewUuid != null && !expectedViewUuid.isBlank()) {
                body.put("expected_view_uuid", expectedViewUuid);
            }
            if (expectedDialect != null && !expectedDialect.isBlank()) {
                body.put("expected_dialect", expectedDialect);
            }
        }
        if (operationMetadata != null) {
            body.put("author", operationMetadata.author());
            body.put("message", operationMetadata.message());
        }
        HoglakeDtos.View result = post(namespacePath(namespace, "/views"), body, new TypeReference<HoglakeDtos.View>() {});
        if (result == null || result.name() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake create view response; outcome may be unknown");
        }
        return result;
    }

    public void dropView(String namespace, String view, HoglakeDtos.OperationMetadata operationMetadata)
    {
        try {
            validateLifecycleResult(write(
                    "DELETE",
                    viewPath(namespace, view, "?" + operationMetadataQuery(operationMetadata)),
                    null,
                    new TypeReference<HoglakeDtos.CommitResult>() {}));
        }
        catch (TrinoException e) {
            if (HOGLAKE_CATALOG_NOT_FOUND.toErrorCode().equals(e.getErrorCode())) {
                throw new ViewNotFoundException(new SchemaTableName(namespace, view), e);
            }
            throw e;
        }
    }

    public HoglakeDtos.View renameView(String namespace, String view, String newName, HoglakeDtos.OperationMetadata operationMetadata)
    {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("new_name", newName);
        if (operationMetadata != null) {
            body.put("author", operationMetadata.author());
            body.put("message", operationMetadata.message());
        }
        HoglakeDtos.View result;
        try {
            result = post(viewPath(namespace, view, "/rename"), body, new TypeReference<HoglakeDtos.View>() {});
        }
        catch (TrinoException e) {
            if (HOGLAKE_CATALOG_NOT_FOUND.toErrorCode().equals(e.getErrorCode())) {
                throw new ViewNotFoundException(new SchemaTableName(namespace, view), e);
            }
            throw e;
        }
        if (result == null || result.name() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake rename view response; outcome may be unknown");
        }
        return result;
    }

    public List<HoglakeDtos.View> listLocalViews(String namespace)
    {
        List<HoglakeDtos.View> all = new ArrayList<>();
        String after = null;
        for (int page = 0; page < 1000; page++) {
            String suffix = after == null ? "/views" : "/views?after=" + encode(after);
            Optional<HoglakeDtos.LocalViewList> pageResponse = get(namespacePath(namespace, suffix), new TypeReference<HoglakeDtos.LocalViewList>() {});
            if (pageResponse.isEmpty()) {
                return page == 0 ? List.of() : List.copyOf(all);
            }
            HoglakeDtos.LocalViewList response = pageResponse.get();
            if (response.views() != null) {
                all.addAll(response.views());
            }
            String nextAfter = response.nextAfter();
            if (nextAfter == null || nextAfter.isEmpty()) {
                return List.copyOf(all);
            }
            if (after != null && nextAfter.compareTo(after) <= 0) {
                throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake pagination cursor");
            }
            after = nextAfter;
        }
        throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Hoglake view pagination exceeded limit");
    }

    public Optional<HoglakeDtos.View> getLocalView(String namespace, String view)
    {
        return get(viewPath(namespace, view, ""), new TypeReference<HoglakeDtos.View>() {});
    }

    public HoglakeDtos.View createLocalView(
            String namespace,
            String name,
            String dialect,
            String sql,
            boolean replace,
            String expectedViewUuid,
            String expectedDialect)
    {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("name", name);
        body.put("dialect", dialect);
        body.put("sql", sql);
        if (replace) {
            body.put("replace", true);
            if (expectedViewUuid != null && !expectedViewUuid.isBlank()) {
                body.put("expected_view_uuid", expectedViewUuid);
            }
            if (expectedDialect != null && !expectedDialect.isBlank()) {
                body.put("expected_dialect", expectedDialect);
            }
        }
        HoglakeDtos.View result;
        try {
            result = post(namespacePath(namespace, "/views"), body, new TypeReference<HoglakeDtos.View>() {});
        }
        catch (TrinoException e) {
            if (!replace && StandardErrorCode.TRANSACTION_CONFLICT.toErrorCode().equals(e.getErrorCode())) {
                throw new TrinoException(StandardErrorCode.ALREADY_EXISTS, "Hoglake view already exists");
            }
            throw e;
        }
        if (result == null || result.name() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake create view response; outcome may be unknown");
        }
        return result;
    }

    public void dropLocalView(String namespace, String view, String viewUuid)
    {
        String suffix = (viewUuid != null && !viewUuid.isBlank()) ? "?view_uuid=" + encode(viewUuid) : "";
        HoglakeDtos.LocalViewDrop result;
        try {
            result = write(
                    "DELETE",
                    viewPath(namespace, view, suffix),
                    null,
                    new TypeReference<HoglakeDtos.LocalViewDrop>() {});
        }
        catch (TrinoException e) {
            if (HOGLAKE_CATALOG_NOT_FOUND.toErrorCode().equals(e.getErrorCode())) {
                throw new ViewNotFoundException(new SchemaTableName(namespace, view), e);
            }
            throw e;
        }
        if (result == null || result.droppedSnapshot() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake drop view response; outcome may be unknown");
        }
    }

    public HoglakeDtos.View renameLocalView(String namespace, String view, String newName)
    {
        HoglakeDtos.View result;
        try {
            result = post(
                    viewPath(namespace, view, "/rename"),
                    Map.of("new_name", newName),
                    new TypeReference<HoglakeDtos.View>() {});
        }
        catch (TrinoException e) {
            if (HOGLAKE_CATALOG_NOT_FOUND.toErrorCode().equals(e.getErrorCode())) {
                throw new ViewNotFoundException(new SchemaTableName(namespace, view), e);
            }
            throw e;
        }
        if (result == null || result.name() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake rename view response; outcome may be unknown");
        }
        return result;
    }

    public void dropLocalTable(String namespace, String table, String tableUuid)
    {
        HoglakeDtos.LocalTableDrop result = write(
                "DELETE",
                tablePath(namespace, table, "?table_uuid=" + encode(tableUuid)),
                null,
                new TypeReference<HoglakeDtos.LocalTableDrop>() {});
        if (result == null || result.droppedSnapshot() == null || !tableUuid.equals(result.tableUuid())) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake drop table response; outcome may be unknown");
        }
    }

    public HoglakeDtos.LocalCommitResponse commitLocalTable(String namespace, String table, HoglakeDtos.LocalCommitRequest request)
    {
        HoglakeDtos.LocalCommitResponse result = post(
                tablePath(namespace, table, "/commit"),
                request,
                new TypeReference<HoglakeDtos.LocalCommitResponse>() {});
        if (result == null || result.snapshotId() == null || !request.tableUuid().equals(result.tableUuid())) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake commit response; outcome may be unknown");
        }
        return result;
    }

    public List<HoglakeDtos.Namespace> listNamespaces()
    {
        return get(catalogPath("/namespaces"), new TypeReference<List<HoglakeDtos.Namespace>>() {})
                .orElseThrow(this::catalogNotFound);
    }

    public void createNamespace(String name)
    {
        HoglakeDtos.Namespace result = post(catalogPath("/namespaces"), Map.of("name", name), new TypeReference<HoglakeDtos.Namespace>() {});
        if (!name.equals(result.name()) || result.namespaceId() == null) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake namespace response; outcome may be unknown");
        }
    }

    public HoglakeDtos.Namespace getNamespace(String name)
    {
        return findNamespace(name).orElseThrow(() -> new SchemaNotFoundException(name));
    }

    /**
     * The namespace, or empty when the server has none of this name for this caller.
     */
    public Optional<HoglakeDtos.Namespace> findNamespace(String name)
    {
        return get(namespacePath(name, ""), new TypeReference<HoglakeDtos.Namespace>() {});
    }

    public void dropNamespace(String name, long expectedNamespaceId, HoglakeDtos.OperationMetadata operationMetadata)
    {
        validateLifecycleResult(write("DELETE", namespacePath(name, "?expected_namespace_id=" + expectedNamespaceId + "&" + operationMetadataQuery(operationMetadata)), Map.of(), new TypeReference<HoglakeDtos.CommitResult>() {}));
    }

    public void alterColumns(String namespace, String table, String expectedTableUuid, long readSnapshot, Map<String, Object> operation)
    {
        HoglakeDtos.Table result = post(
                tablePath(namespace, table, "/alter?expected_table_uuid=" + encode(expectedTableUuid) + "&read_snapshot=" + readSnapshot),
                Map.of("ops", List.of(operation)),
                new TypeReference<HoglakeDtos.Table>() {});
        if (!expectedTableUuid.equals(result.tableUuid())) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake alteration response; outcome may be unknown");
        }
    }

    public List<HoglakeDtos.TableSummary> listTables(String namespace)
    {
        return get(namespacePath(namespace, "/tables"), new TypeReference<List<HoglakeDtos.TableSummary>>() {})
                .orElseThrow(() -> new SchemaNotFoundException(namespace));
    }

    /**
     * The table at head (listing surfaces; queries pin via the snapshot overload).
     */
    public Optional<HoglakeDtos.Table> getTable(String namespace, String table)
    {
        return get(tablePath(namespace, table, ""), new TypeReference<HoglakeDtos.Table>() {});
    }

    /**
     * Request a table with {@code ?totals=true}; falls back to the plain table lookup
     * when talking to an older server that rejects the {@code totals=true} query parameter.
     */
    public Optional<HoglakeDtos.Table> getTableWithTotals(String namespace, String table)
    {
        URI uri = URI.create(baseUri + tablePath(namespace, table, "?totals=true"));
        FetchedResponse response = fetch(uri, requestTimeout, true);
        if (response.statusCode() == 400) {
            response.close();
            return getTable(namespace, table);
        }
        return interpret(uri, response, new TypeReference<HoglakeDtos.Table>() {});
    }

    /**
     * The table at a pinned snapshot.
     */
    public Optional<HoglakeDtos.Table> getTable(String namespace, String table, long snapshot)
    {
        return get(tablePath(namespace, table, "?snapshot=" + snapshot),
                new TypeReference<HoglakeDtos.Table>() {});
    }

    /**
     * Every data file paired with its live DV at the pinned snapshot, with no
     * optional parts ({@code snapshot=N} only): the writer's view, which
     * needs neither statistics nor row-group offsets.
     */
    public List<HoglakeDtos.ScanFile> scan(String namespace, String table, long snapshot)
    {
        return fetchScan(namespace, table, "/scan?snapshot=" + snapshot);
    }

    /**
     * Fetch visible data files and deletion vectors for one pinned snapshot and table UUID.
     */
    public boolean isLocalOnly()
    {
        return localOnly;
    }

    public List<HoglakeDtos.ScanFile> scanPinned(String namespace, String table, long snapshot, String tableUuid)
    {
        checkArgument(snapshot >= 0, "snapshot must be non-negative: %s", snapshot);
        checkArgument(tableUuid != null && !tableUuid.isBlank(), "tableUuid must be non-blank");
        return fetchScan(namespace, table, "/scan?snapshot=" + snapshot + "&table_uuid=" + encode(tableUuid));
    }

    /**
     * The split source for a read: {@link #scan(String, String, long)} plus
     * each file's row-group start offsets ({@code include=split_offsets}),
     * which split planning cuts on when present. A non-empty
     * {@code statsFields} also requests each provided file's statistics for
     * those field ids, so planning can prune files
     * ({@code include=column_stats,split_offsets&stats_fields=...}, ids
     * ascending).
     *
     * <p>Both parts are optional for planning, and a catalog that predates
     * one refuses it with a 422 naming the unknown value. That refusal
     * retries the scan without the named values, and they are left out of
     * this client's planning scans for {@link #REJECTED_INCLUDE_RETENTION},
     * after which they are requested again. Every other failure, including
     * any other 422, is reported as for any request.
     */
    public List<HoglakeDtos.ScanFile> planningScan(String namespace, String table, long snapshot, Set<Long> statsFields)
    {
        return planningScan(namespace, table, snapshot, Optional.empty(), statsFields);
    }

    /**
     * Pinned planning scan for remote served tables: pins {@code snapshot} and
     * {@code table_uuid} while requesting row-group offsets and, when
     * {@code statsFields} is non-empty (and within {@link #MAX_PINNED_STATS_FIELDS}),
     * per-file column bounds for those positive field ids.
     */
    public List<HoglakeDtos.ScanFile> planningScanPinned(String namespace, String table, long snapshot, String tableUuid, Set<Long> statsFields)
    {
        checkArgument(snapshot >= 0, "snapshot must be non-negative: %s", snapshot);
        checkArgument(tableUuid != null && !tableUuid.isBlank(), "tableUuid must be non-blank");
        requireNonNull(statsFields, "statsFields is null");
        for (Long fieldId : statsFields) {
            checkArgument(fieldId != null && fieldId > 0, "statsField must be positive: %s", fieldId);
        }
        Set<Long> boundedStatsFields = statsFields.size() <= MAX_PINNED_STATS_FIELDS ? statsFields : Set.of();
        return planningScan(namespace, table, snapshot, Optional.of(tableUuid), boundedStatsFields);
    }

    private List<HoglakeDtos.ScanFile> planningScan(String namespace, String table, long snapshot, Optional<String> tableUuid, Set<Long> statsFields)
    {
        ScanIncludeSupport columnStatsSupport = scanIncludeCapabilities.columnStatsSupport();
        ScanIncludeSupport splitOffsetsSupport = scanIncludeCapabilities.splitOffsetsSupport();
        boolean columnStats = !statsFields.isEmpty() && columnStatsSupport.shouldRequest();
        boolean splitOffsets = splitOffsetsSupport.shouldRequest();
        while (true) {
            URI uri = URI.create(baseUri + tablePath(namespace, table, planningQuery(snapshot, tableUuid, columnStats ? statsFields : Set.of(), splitOffsets)));
            FetchedResponse response = fetch(uri, requestTimeout, true);
            boolean retry = false;
            try {
                if (tableUuid.isPresent() && (columnStats || splitOffsets) && isInvalidScopedScanQuery(response)) {
                    if (columnStats) {
                        columnStatsSupport.markRejected();
                        columnStats = false;
                    }
                    if (splitOffsets) {
                        splitOffsetsSupport.markRejected();
                        splitOffsets = false;
                    }
                    retry = true;
                }
                else if (columnStats && isColumnStatsCapExceeded(response)) {
                    // Per-scan budget cap: retry this scan without optional column_stats while keeping split_offsets.
                    columnStats = false;
                    retry = true;
                }
                else {
                    Set<String> unknown = unknownIncludes(response);
                    if (columnStats && unknown.contains(COLUMN_STATS)) {
                        columnStatsSupport.markRejected();
                        columnStats = false;
                        retry = true;
                    }
                    if (splitOffsets && unknown.contains(SPLIT_OFFSETS)) {
                        splitOffsetsSupport.markRejected();
                        splitOffsets = false;
                        retry = true;
                    }
                }
            }
            catch (RuntimeException failure) {
                closeQuietly(response);
                throw failure;
            }
            if (retry) {
                closeQuietly(response);
                continue;
            }
            Optional<List<HoglakeDtos.ScanFile>> files = interpret(uri, response, new TypeReference<List<HoglakeDtos.ScanFile>>() {});
            if (columnStats) {
                columnStatsSupport.markAccepted();
            }
            if (splitOffsets) {
                splitOffsetsSupport.markAccepted();
            }
            return files.orElseThrow(() -> new TableNotFoundException(new SchemaTableName(namespace, table)));
        }
    }

    private static String planningQuery(long snapshot, Optional<String> tableUuid, Set<Long> statsFields, boolean splitOffsets)
    {
        List<String> includes = new ArrayList<>();
        if (!statsFields.isEmpty()) {
            includes.add(COLUMN_STATS);
        }
        if (splitOffsets) {
            includes.add(SPLIT_OFFSETS);
        }
        String query = "/scan?snapshot=" + snapshot;
        if (tableUuid.isPresent()) {
            query += "&table_uuid=" + encode(tableUuid.get());
        }
        if (!includes.isEmpty()) {
            query += "&include=" + String.join(",", includes);
        }
        if (!statsFields.isEmpty()) {
            query += "&stats_fields=" + statsFields.stream()
                    .sorted()
                    .map(String::valueOf)
                    .collect(joining(","));
        }
        return query;
    }

    private JsonNode parseErrorBody(FetchedResponse response)
    {
        if (response.errorBody() == null) {
            return null;
        }
        try {
            return DEFAULT_MAPPER.readTree(response.errorBody());
        }
        catch (IOException ignored) {
            return null;
        }
    }

    /**
     * Older served-scan hosts reject {@code include} on scoped pinned scans with
     * HTTP 400 {@code "invalid scoped scan query"}.
     */
    private boolean isInvalidScopedScanQuery(FetchedResponse response)
    {
        if (response.statusCode() != 400) {
            return false;
        }
        JsonNode error = parseErrorBody(response);
        if (error == null) {
            return false;
        }
        String code = error.path("error").asText();
        return (code.isEmpty() || "bad_request".equals(code))
                && INVALID_SCOPED_SCAN_QUERY.equals(error.path("detail").asText());
    }

    /**
     * Optional per-file column stats can exceed the server's response budget on
     * large tables (HTTP 422 {@code column_stats_cap_exceeded}).
     */
    private boolean isColumnStatsCapExceeded(FetchedResponse response)
    {
        if (response.statusCode() != 422) {
            return false;
        }
        JsonNode error = parseErrorBody(response);
        if (error == null) {
            return false;
        }
        String code = error.path("error").asText();
        if (COLUMN_STATS_CAP_EXCEEDED.equals(code)) {
            return true;
        }
        return "validation".equals(code) && error.path("detail").asText().startsWith(COLUMN_STATS_CAP_DETAIL_PREFIX);
    }

    /**
     * The include values a scan response refuses as unknown: those named by
     * a 422 {@code {"error": "validation", "detail": "include: unknown
     * value(s) 'a', 'b'; supported: ..."}}, and none for any other response.
     */
    private Set<String> unknownIncludes(FetchedResponse response)
    {
        if (response.statusCode() != 422) {
            return ImmutableSet.of();
        }
        JsonNode error = parseErrorBody(response);
        if (error == null || !"validation".equals(error.path("error").asText())) {
            return ImmutableSet.of();
        }
        String detail = error.path("detail").asText();
        int end = detail.indexOf(UNKNOWN_INCLUDE_SUFFIX);
        if (!detail.startsWith(UNKNOWN_INCLUDE_PREFIX) || end < 0) {
            return ImmutableSet.of();
        }
        ImmutableSet.Builder<String> values = ImmutableSet.builder();
        Matcher matcher = QUOTED_VALUE.matcher(detail.substring(UNKNOWN_INCLUDE_PREFIX.length(), end));
        while (matcher.find()) {
            values.add(matcher.group(1));
        }
        return values.build();
    }

    private List<HoglakeDtos.ScanFile> fetchScan(String namespace, String table, String query)
    {
        return get(tablePath(namespace, table, query),
                new TypeReference<List<HoglakeDtos.ScanFile>>() {})
                .orElseThrow(() -> new TableNotFoundException(new SchemaTableName(namespace, table)));
    }

    public HoglakeDtos.Table createTable(String namespace, String table, List<HoglakeDtos.ColumnDefinition> columns)
    {
        return post(namespacePath(namespace, "/tables"),
                new HoglakeDtos.CreateTable(table, columns),
                new TypeReference<HoglakeDtos.Table>() {});
    }

    /**
     * @param replacement the table that the creation replaces, or null to create a table
     * @param operationMetadata who replaces the table and why, which the server requires to
     *         replace an existing table, or null otherwise
     */
    public HoglakeDtos.TableCreation prepareTableCreation(String operationId, String namespace, String table, List<HoglakeDtos.ColumnDefinition> columns, HoglakeDtos.ReplacementTarget replacement, List<HoglakeDtos.PartitionField> partitionFields, List<HoglakeDtos.SortField> sortFields, String comment, Map<String, String> properties, HoglakeDtos.OperationMetadata operationMetadata)
    {
        checkArgument(operationMetadata != null || replacement == null || replacement.expectedTableUuid() == null, "Replacing an existing table requires operation metadata");
        Map<String, Object> definition = new HashMap<>();
        if (operationMetadata != null) {
            definition.put("author", operationMetadata.author());
            definition.put("message", operationMetadata.message());
        }
        if (comment != null) {
            definition.put("comment", comment);
        }
        if (!properties.isEmpty()) {
            definition.put("properties", properties);
        }
        boolean metadata = comment != null || !properties.isEmpty() || columns.stream().anyMatch(HoglakeDtos.ColumnDefinition::hasComments);
        if (!partitionFields.isEmpty()) {
            definition.put("partition_fields", partitionFields);
        }
        if (!sortFields.isEmpty()) {
            definition.put("sort_fields", sortFields);
        }
        definition.put("namespace", namespace);
        definition.put("name", table);
        definition.put("columns", columns);
        if (replacement != null) {
            definition.put("replacement", replacement);
        }
        return write(
                "PUT",
                catalogPath("/table-creations/" + encode(operationId) + (metadata ? "/metadata" : !sortFields.isEmpty() ? "/sorted" : partitionFields.isEmpty() ? "" : "/partitioned")),
                definition,
                new TypeReference<HoglakeDtos.TableCreation>() {});
    }

    public String claimUpload(String owner, String prefix, String kind)
    {
        String id = UUID.randomUUID().toString();
        // Repeatable: a second PUT of this id and owner answers the claim the first one made
        HoglakeDtos.UploadClaim claim = repeatableWrite("PUT", catalogPath("/uploads/" + id), Map.of("owner", owner, "prefix", prefix, "file_kind", kind), new TypeReference<HoglakeDtos.UploadClaim>() {});
        String normalized = prefix.endsWith("/") ? prefix : prefix + "/";
        if (!id.equals(claim.uploadId()) || !owner.equals(claim.owner()) || !"active".equals(claim.state()) || claim.path() == null || !claim.path().startsWith(normalized + "trino-upload/")) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid upload claim response");
        }
        return claim.path();
    }

    public void renewUploads(String owner)
    {
        repeatableWrite("POST", catalogPath("/uploads/renew"), Map.of("owner", owner), new TypeReference<Map<String, Integer>>() {});
    }

    public void abandonUploads(String owner, List<String> paths)
    {
        repeatableWrite("POST", catalogPath("/uploads/abandon"), Map.of("owner", owner, "paths", paths), new TypeReference<Map<String, Integer>>() {});
    }

    public HoglakeDtos.TableCreation publishTableCreation(String operationId, List<HoglakeDtos.FileRegistration> files)
    {
        return validateCreationReceipt(operationId, post(catalogPath("/table-creations/" + encode(operationId) + "/commit"), Map.of("files", files), new TypeReference<HoglakeDtos.TableCreation>() {}));
    }

    public HoglakeDtos.TableCreation publishTableCreation(String operationId, List<HoglakeDtos.FileRegistration> files, boolean claimedUploads)
    {
        if (!claimedUploads) {
            return publishTableCreation(operationId, files);
        }
        return validateCreationReceipt(operationId, post(catalogPath("/table-creations/" + encode(operationId) + "/commit/uploads"), Map.of("files", files), new TypeReference<HoglakeDtos.TableCreation>() {}));
    }

    public HoglakeDtos.TableCreation getTableCreation(String operationId)
    {
        return validateCreationReceipt(operationId, get(catalogPath("/table-creations/" + encode(operationId)), new TypeReference<HoglakeDtos.TableCreation>() {})
                .orElseThrow(() -> new TrinoException(HOGLAKE_CATALOG_NOT_FOUND, "Hoglake creation operation not found: " + operationId)));
    }

    private static HoglakeDtos.TableCreation validateCreationReceipt(String operationId, HoglakeDtos.TableCreation receipt)
    {
        if (!operationId.equals(receipt.operationId()) || receipt.tableUuid() == null ||
                (receipt.state() == null || !List.of("prepared", "committed", "rejected", "aborted").contains(receipt.state())) ||
                ("committed".equals(receipt.state()) && (receipt.snapshotId() == null || receipt.snapshotId() <= 0))) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake creation receipt; inspect operation " + operationId);
        }
        return receipt;
    }

    public void abortTableCreation(String operationId)
    {
        post(catalogPath("/table-creations/" + encode(operationId) + "/abort"), Map.of(), new TypeReference<HoglakeDtos.TableCreation>() {});
    }

    public void renameTable(String namespace, String table, String newName)
    {
        post(tablePath(namespace, table, "/alter"), Map.of("ops", List.of(Map.of("op", "rename_table", "new_name", newName))), new TypeReference<HoglakeDtos.Table>() {});
    }

    public void renameTable(String namespace, String table, String newName, String expectedTableUuid)
    {
        HoglakeDtos.Table result = post(
                tablePath(namespace, table, "/alter?expected_table_uuid=" + encode(expectedTableUuid)),
                Map.of("ops", List.of(Map.of("op", "rename_table", "new_name", newName))),
                new TypeReference<HoglakeDtos.Table>() {});
        if (!expectedTableUuid.equals(result.tableUuid()) || !newName.equals(result.name())) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake rename response; outcome may be unknown");
        }
    }

    public void dropTable(String namespace, String table, String expectedTableUuid, HoglakeDtos.OperationMetadata operationMetadata)
    {
        validateLifecycleResult(write("DELETE", tablePath(namespace, table, "?expected_table_uuid=" + encode(expectedTableUuid) + "&" + operationMetadataQuery(operationMetadata)), Map.of(), new TypeReference<HoglakeDtos.CommitResult>() {}));
    }

    public void truncateTable(String namespace, String table, String expectedTableUuid, HoglakeDtos.OperationMetadata operationMetadata)
    {
        validateLifecycleResult(post(tablePath(namespace, table, "/truncate?expected_table_uuid=" + encode(expectedTableUuid)), operationMetadata, new TypeReference<HoglakeDtos.CommitResult>() {}));
    }

    // The server reads the metadata of a DELETE from its query
    private static String operationMetadataQuery(HoglakeDtos.OperationMetadata operationMetadata)
    {
        return "author=" + encode(operationMetadata.author()) + "&message=" + encode(operationMetadata.message());
    }

    private static void validateLifecycleResult(HoglakeDtos.CommitResult result)
    {
        if (result.snapshotId() <= 0) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake lifecycle response; outcome may be unknown");
        }
    }

    public void dropStagingTable(String namespace, String table, HoglakeDtos.OperationMetadata operationMetadata)
    {
        write("DELETE", tablePath(namespace, table, "?" + operationMetadataQuery(operationMetadata)), Map.of(), new TypeReference<Object>() {}, true);
    }

    public void commit(HoglakeDtos.Commit request)
    {
        commit(request, false, false, false);
    }

    public void commitMutation(HoglakeDtos.Commit request)
    {
        commit(request, true, false, false);
    }

    public void commitClaimed(HoglakeDtos.Commit request, boolean mutation)
    {
        commit(request, mutation, true, false);
    }

    public void commitTransaction(HoglakeDtos.Commit request)
    {
        commit(request, true, true, true);
    }

    private void commit(HoglakeDtos.Commit request, boolean mutation, boolean claimedUploads, boolean transaction)
    {
        String requestId = requestId(queryId);
        commitWithRecovery(request.operationId(), timeout -> commitOnce(request, timeout, mutation, claimedUploads, transaction, requestId));
    }

    /**
     * Ends files and appends files in one snapshot. The result is the number of data files the
     * commit ended, or empty when only a receipt confirms the commit and so the count is unknown.
     */
    public OptionalLong commitReplacement(HoglakeDtos.ReplacementCommit request)
    {
        AtomicReference<OptionalLong> ended = new AtomicReference<>(OptionalLong.empty());
        String requestId = requestId(queryId);
        commitWithRecovery(request.operationId(), timeout -> {
            HoglakeDtos.CommitResult result = write("POST", catalogPath("/commit/replacements/prepared"), request, new TypeReference<HoglakeDtos.CommitResult>() {}, timeout, false, requestId, false);
            if (result.snapshotId() <= 0 || (result.endedFiles() != null && result.endedFiles() < 0)) {
                throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Hoglake replacement response is missing a valid snapshot; commit outcome may be unknown");
            }
            // A replay answered from the receipt has no count
            if (result.endedFiles() == null) {
                return;
            }
            ended.set(OptionalLong.of(result.endedFiles()));
        });
        return ended.get();
    }

    @FunctionalInterface
    private interface CommitAttempt
    {
        void send(Duration timeout);
    }

    private void commitWithRecovery(String operationId, CommitAttempt attempt)
    {
        try {
            attempt.send(requestTimeout);
            return;
        }
        catch (TrinoException failure) {
            if (operationId == null || isDefiniteCommitRejection(failure)) {
                throw failure;
            }
            // Absence does not fence the original request. Every retry uses the
            // same operation and payload, so the server serializes publication.
            // Recovery gets one request-timeout budget, including waits and IO.
            long recoveryStarted = System.nanoTime();
            RuntimeException lastFailure = failure;
            for (int attemptNumber = 0; attemptNumber < 3; attemptNumber++) {
                if (Thread.currentThread().isInterrupted()) {
                    break;
                }
                try {
                    Duration delay = backoff(attemptNumber);
                    if (lastFailure instanceof RetryAfterException retryAfter && retryAfter.delay.compareTo(delay) > 0) {
                        delay = retryAfter.delay;
                    }
                    if (delay.compareTo(remainingRecoveryTime(recoveryStarted)) >= 0) {
                        break;
                    }
                    Thread.sleep(delay);
                    if (commitReceipt(operationId, remainingRecoveryTime(recoveryStarted)).isPresent()) {
                        return;
                    }
                    if (attemptNumber < 2) {
                        attempt.send(remainingRecoveryTime(recoveryStarted));
                        return;
                    }
                }
                catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    failure.addSuppressed(interrupted);
                    break;
                }
                catch (RuntimeException recoveryFailure) {
                    failure.addSuppressed(recoveryFailure);
                    lastFailure = recoveryFailure;
                }
            }
            throw new TrinoException(
                    HOGLAKE_CATALOG_UNAVAILABLE,
                    "Hoglake write outcome is unknown; preserve files and inspect operation " + operationId,
                    failure);
        }
    }

    public Optional<HoglakeDtos.CommitReceipt> commitReceipt(String operationId)
    {
        return commitReceipt(operationId, requestTimeout);
    }

    private Optional<HoglakeDtos.CommitReceipt> commitReceipt(String operationId, Duration timeout)
    {
        Optional<HoglakeDtos.CommitReceipt> receipt = get(catalogPath("/commit/receipts/" + encode(operationId)), new TypeReference<HoglakeDtos.CommitReceipt>() {}, timeout);
        receipt.ifPresent(result -> {
            if (!operationId.equals(result.operationId()) || result.snapshotId() <= 0) {
                throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake write receipt for operation " + operationId);
            }
        });
        return receipt;
    }

    private Duration remainingRecoveryTime(long started)
    {
        Duration remaining = requestTimeout.minusNanos(System.nanoTime() - started);
        if (remaining.isNegative() || remaining.isZero()) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "Hoglake write recovery deadline exceeded");
        }
        return remaining;
    }

    private static boolean isDefiniteCommitRejection(TrinoException failure)
    {
        return failure.getErrorCode().equals(StandardErrorCode.TRANSACTION_CONFLICT.toErrorCode()) ||
                failure.getErrorCode().equals(StandardErrorCode.INVALID_ARGUMENTS.toErrorCode()) ||
                failure.getErrorCode().equals(HOGLAKE_SNAPSHOT_EXPIRED.toErrorCode()) ||
                failure.getErrorCode().equals(HOGLAKE_CATALOG_NOT_FOUND.toErrorCode());
    }

    private void commitOnce(HoglakeDtos.Commit request, Duration timeout, boolean mutation, boolean claimedUploads, boolean transaction, String requestId)
    {
        // The required-key endpoint also protects against an older replica
        // silently ignoring the ID after capability negotiation.
        String path = "/commit";
        if (request.operationId() != null) {
            path = request.deletes().isEmpty() ? "/commit/prepared" : "/commit/deletes/prepared";
        }
        if (mutation) {
            path = "/commit/mutations/prepared";
        }
        if (claimedUploads) {
            path = "/commit/uploads";
        }
        if (transaction) {
            path = "/commit/transaction";
        }
        HoglakeDtos.CommitResult result = write("POST", catalogPath(path), request, new TypeReference<HoglakeDtos.CommitResult>() {}, timeout, false, requestId, false);
        if (result.snapshotId() <= 0) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Hoglake commit response is missing a valid snapshot; commit outcome may be unknown");
        }
    }

    private <T> T post(String path, Object body, TypeReference<T> type)
    {
        return write("POST", path, body, type);
    }

    private <T> T write(String method, String path, Object body, TypeReference<T> type)
    {
        return write(method, path, body, type, false);
    }

    private <T> T write(String method, String path, Object body, TypeReference<T> type, boolean ignoreMissing)
    {
        return write(method, path, body, type, requestTimeout, ignoreMissing, requestId(queryId), false);
    }

    /**
     * A write that does the same when sent twice, so a 429 or 503 answer is retried.
     */
    private <T> T repeatableWrite(String method, String path, Object body, TypeReference<T> type)
    {
        return write(method, path, body, type, requestTimeout, false, requestId(queryId), true);
    }

    private <T> T write(String method, String path, Object body, TypeReference<T> type, Duration timeout, boolean ignoreMissing, String requestId, boolean repeatable)
    {
        URI uri = URI.create(baseUri + path);
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder(uri)
                    .timeout(timeout)
                    .header("Accept", "application/json")
                    .header(REQUEST_ID_HEADER, requestId);
            if (body != null) {
                builder.header("Content-Type", "application/json")
                        .method(method, HttpRequest.BodyPublishers.ofByteArray(DEFAULT_MAPPER.writeValueAsBytes(body)));
            }
            else {
                builder.method(method, HttpRequest.BodyPublishers.noBody());
            }
            HttpRequest request = builder.build();
            // Send once at the transport layer unless the write is repeatable.
            // Recovery of any other belongs to the caller and requires a durable
            // operation ID.
            HttpResponse<String> response = repeatable
                    ? sendRetryingBusy(request, HttpResponse.BodyHandlers.ofString())
                    : send(request, HttpResponse.BodyHandlers.ofString());
            int status = response.statusCode();
            if (status == 409) {
                if (method.equals("POST") && isAlreadyExists(response.body())) {
                    throw new TrinoException(StandardErrorCode.ALREADY_EXISTS, "Hoglake resource already exists");
                }
                throw new TrinoException(StandardErrorCode.TRANSACTION_CONFLICT, "Hoglake write conflict: " + response.body());
            }
            if (status == 404 && ignoreMissing) {
                return null;
            }
            if (status == 410) {
                throw new TrinoException(HOGLAKE_SNAPSHOT_EXPIRED, "Hoglake write snapshot expired");
            }
            if (status == 404) {
                throw new TrinoException(HOGLAKE_CATALOG_NOT_FOUND, "Hoglake write target not found");
            }
            if (status == 400 || status == 422) {
                throw new TrinoException(StandardErrorCode.INVALID_ARGUMENTS, "Hoglake rejected write: " + response.body());
            }
            if (status == 429 || status >= 500) {
                throw new RetryAfterException("Hoglake write failed with HTTP " + status + "; commit outcome may be unknown", response.headers());
            }
            if (status != 200 && status != 201) {
                throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Unexpected Hoglake write status: " + status);
            }
            try {
                T result = DEFAULT_MAPPER.readValue(response.body(), type);
                if (result == null) {
                    throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Null Hoglake write response; write may have succeeded");
                }
                return result;
            }
            catch (IOException e) {
                throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Malformed Hoglake write response; write may have succeeded", e);
            }
        }
        catch (IOException e) {
            throw new TrinoException(HOGLAKE_CATALOG_UNAVAILABLE, "Hoglake write request failed; write outcome may be unknown", e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Hoglake write interrupted; write outcome may be unknown", e);
        }
    }

    /**
     * The request as user-visible text: its method and URL.
     */
    private String describe(URI uri)
    {
        return "GET " + uri;
    }

    /**
     * A failed answer as user-visible text: the request, the status and the body.
     */
    private String describe(URI uri, FetchedResponse response)
    {
        return describe(uri) + " -> HTTP " + response.statusCode() + ": " + response.errorBody();
    }

    private boolean isAlreadyExists(String body)
    {
        try {
            JsonNode error = DEFAULT_MAPPER.readTree(body);
            return error != null && "already_exists".equals(error.path("error").asText());
        }
        catch (IOException ignored) {
            // An unrecognized conflict must not make IF NOT EXISTS report success.
            return false;
        }
    }

    @Override
    public void close()
    {
        // Release the selector thread and executor without waiting on
        // in-flight requests (connector shutdown must not hang on a
        // stuck control-plane call).
        if (ownsHttpClient) {
            httpClient.shutdownNow();
        }
    }

    // ---- transport ---------------------------------------------------------

    /**
     * GET + parse; empty on 404, coded TrinoException on every other failure.
     * A 429 or 503 is retried.
     */
    private <T> Optional<T> get(String path, TypeReference<T> type)
    {
        URI uri = URI.create(baseUri + path);
        return interpret(uri, fetch(uri, requestTimeout, true), type);
    }

    /**
     * A receipt lookup of write recovery, which retries it itself.
     */
    private <T> Optional<T> get(String path, TypeReference<T> type, Duration timeout)
    {
        URI uri = URI.create(baseUri + path);
        return interpret(uri, fetch(uri, timeout, false), type);
    }

    /**
     * GET; coded TrinoException on transport failure, the response as
     * received otherwise.
     */
    private FetchedResponse fetch(URI uri, Duration timeout, boolean retryBusy)
    {
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(timeout)
                .header("Accept", "application/json")
                .header("Accept-Encoding", "gzip")
                .header(REQUEST_ID_HEADER, requestId(queryId))
                .GET()
                .build();
        try {
            HttpResponse<InputStream> response = retryBusy
                    ? sendRetryingBusy(request, HttpResponse.BodyHandlers.ofInputStream())
                    : send(request, HttpResponse.BodyHandlers.ofInputStream());
            int status = response.statusCode();
            if (status == 200) {
                return new FetchedResponse(status, response.headers(), response.body(), null);
            }
            if (status == 404) {
                closeQuietly(response.body());
                return new FetchedResponse(status, response.headers(), null, null);
            }
            String errorBody = readErrorBody(uri, response);
            return new FetchedResponse(status, response.headers(), null, errorBody);
        }
        catch (IOException e) {
            // Connection refused, DNS, timeouts: the control plane (or the
            // network to it) failed — an EXTERNAL fault, not an engine bug.
            throw new TrinoException(
                    HOGLAKE_CATALOG_UNAVAILABLE,
                    "hoglake request failed: " + describe(uri),
                    e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "hoglake request interrupted: " + describe(uri), e);
        }
    }

    private String readErrorBody(URI uri, HttpResponse<InputStream> response)
    {
        try (InputStream raw = response.body();
                InputStream decoded = decodeBody(uri, response.headers(), raw)) {
            return new String(decoded.readNBytes(MAX_ERROR_BODY_BYTES), UTF_8);
        }
        catch (IOException | RuntimeException _) {
            return "";
        }
    }

    /**
     * A GET response parsed; empty on 404, coded TrinoException on every
     * other failure.
     */
    private <T> Optional<T> interpret(URI uri, FetchedResponse response, TypeReference<T> type)
    {
        try (FetchedResponse _ = response) {
            int status = response.statusCode();
            if (status == 404) {
                return Optional.empty();
            }
            if (status == 410) {
                // The catalog's typed expiry signal: the requested snapshot fell
                // below the expiry floor. With pinned-snapshot planning this
                // means "your read snapshot expired during the query".
                throw new TrinoException(HOGLAKE_SNAPSHOT_EXPIRED,
                        "hoglake snapshot expired during query (history below the expiry floor): "
                                + describe(uri, response));
            }
            if (status == 429 || status >= 500) {
                throw new RetryAfterException(
                        "hoglake catalog service error: " + describe(uri, response), response.headers());
            }
            if (status != 200) {
                throw new TrinoException(
                        HOGLAKE_INVALID_RESPONSE,
                        "hoglake request failed: " + describe(uri, response));
            }
            try (InputStream decoded = decodeBody(uri, response.headers(), response.stream())) {
                T result = DEFAULT_MAPPER.readValue(decoded, type);
                if (result == null) {
                    throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Null Hoglake response from " + describe(uri));
                }
                return Optional.of(result);
            }
            catch (HttpTimeoutException e) {
                throw new TrinoException(
                        HOGLAKE_CATALOG_UNAVAILABLE,
                        "hoglake request timed out: " + describe(uri),
                        e);
            }
            catch (IOException e) {
                throw new TrinoException(
                        HOGLAKE_INVALID_RESPONSE,
                        "Malformed hoglake response from " + describe(uri),
                        e);
            }
        }
    }

    private InputStream decodeBody(URI uri, HttpHeaders headers, InputStream raw)
            throws IOException
    {
        List<String> encodings = headers.allValues("Content-Encoding");
        if (encodings.isEmpty()) {
            return raw;
        }
        if (encodings.size() == 1) {
            String encoding = encodings.getFirst().trim();
            if (encoding.equalsIgnoreCase("identity")) {
                return raw;
            }
            if (encoding.equalsIgnoreCase("gzip")) {
                return new GZIPInputStream(raw);
            }
        }
        throw new TrinoException(
                HOGLAKE_INVALID_RESPONSE,
                "Unsupported Content-Encoding from " + describe(uri) + ": " + encodings);
    }

    /**
     * Every request goes through here, so this is where the credential and the
     * User-Agent are attached.
     *
     * A 401 is retried ONCE with a freshly minted token, and that is safe for
     * writes too, despite "send once" above: Hoglake decides authentication
     * before any handler runs, so a 401 means the request did nothing. The
     * cases it covers are the ones a fresh token fixes — revocation, a signing
     * key this Hoglake instance has not loaded yet, expiry by clock skew.
     *
     * The request's timeout is one deadline for all of it: getting a token
     * (waiting for another caller's mint included) and both attempts each get
     * only what is left. Write recovery passes its remaining budget in here,
     * and a retry must not reach the server after that budget has run out.
     */
    private <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> bodyHandler)
            throws IOException, InterruptedException
    {
        routeGuard.check(request.method(), request.uri());
        long deadline = System.nanoTime() + request.timeout().orElseThrow().toNanos();
        Optional<String> token = tokenSource.token(remaining(deadline));
        HttpResponse<T> response = confirmLocalOnly(sendOnce(authorized(request, token, remaining(deadline)), bodyHandler));
        if (response.statusCode() != 401 || token.isEmpty()) {
            return response;
        }
        closeQuietly(response.body());
        tokenSource.invalidate(token.get());
        Optional<String> replacement = tokenSource.token(remaining(deadline));
        return confirmLocalOnly(sendOnce(authorized(request, replacement, remaining(deadline)), bodyHandler));
    }

    /**
     * In local-only mode, refuses every answer without the marker, before any status is
     * read. A server that predates the local-only routes, or a proxy in front of it,
     * answers them without the marker. Its 404 is not absence.
     */
    private <T> HttpResponse<T> confirmLocalOnly(HttpResponse<T> response)
    {
        if (localOnly && !response.headers().allValues(LOCAL_ONLY_MARKER).equals(List.of(LOCAL_ONLY_MARKER_VALUE))) {
            closeQuietly(response.body());
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Hoglake did not confirm the local-only read mode");
        }
        return response;
    }

    /**
     * Sends a request that is safe to repeat, and again after a 429 or 503, at most
     * {@link #BUSY_RETRIES} times. Each wait is the {@link #backoff}, or the answer's
     * Retry-After when longer. The request's timeout bounds every attempt and wait: a
     * wait that would end past it ends the retries, and the last answer is returned.
     */
    private <T> HttpResponse<T> sendRetryingBusy(HttpRequest request, HttpResponse.BodyHandler<T> bodyHandler)
            throws IOException, InterruptedException
    {
        long deadline = System.nanoTime() + request.timeout().orElseThrow().toNanos();
        HttpResponse<T> response = send(request, bodyHandler);
        for (int retry = 0; retry < BUSY_RETRIES && (response.statusCode() == 429 || response.statusCode() == 503); retry++) {
            Duration delay = backoff(retry);
            Duration retryAfter = RetryAfterException.retryAfter(response.headers());
            if (retryAfter.compareTo(delay) > 0) {
                delay = retryAfter;
            }
            if (delay.toNanos() >= deadline - System.nanoTime()) {
                break;
            }
            closeQuietly(response.body());
            Thread.sleep(delay);
            // Every attempt carries the request's headers, its id among them
            response = send(HttpRequest.newBuilder(request, (_, _) -> true).timeout(remaining(deadline)).build(), bodyHandler);
        }
        return response;
    }

    private static void closeQuietly(Object body)
    {
        if (body instanceof Closeable closeable) {
            try {
                closeable.close();
            }
            catch (IOException ignored) {
            }
        }
    }

    /**
     * Exponential backoff with jitter: 100-200 ms, 200-400 ms, then 400-800 ms.
     */
    private static Duration backoff(int attempt)
    {
        long backoffMillis = 100L << attempt;
        return Duration.ofMillis(backoffMillis + ThreadLocalRandom.current().nextLong(backoffMillis));
    }

    private static Duration remaining(long deadline)
            throws HttpTimeoutException
    {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw new HttpTimeoutException("Hoglake request deadline exceeded");
        }
        return Duration.ofNanos(remaining);
    }

    private static HttpRequest authorized(HttpRequest request, Optional<String> token, Duration timeout)
    {
        HttpRequest.Builder builder = HttpRequest.newBuilder(request, (name, _) -> !name.equalsIgnoreCase("Authorization"))
                .timeout(timeout)
                .setHeader("User-Agent", USER_AGENT);
        token.ifPresent(value -> builder.setHeader("Authorization", "Bearer " + value));
        return builder.build();
    }

    private <T> HttpResponse<T> sendOnce(HttpRequest request, HttpResponse.BodyHandler<T> bodyHandler)
            throws IOException, InterruptedException
    {
        // HttpRequest.timeout bounds receiving headers, not consuming the body.
        // Bound the whole response so a stalled body cannot overrun recovery.
        var response = httpClient.sendAsync(request, bodyHandler);
        try {
            return response.get(request.timeout().orElseThrow().toNanos(), NANOSECONDS);
        }
        catch (TimeoutException e) {
            throw new HttpTimeoutException("Hoglake response timed out");
        }
        catch (ExecutionException e) {
            throw new IOException("Hoglake request failed", e.getCause());
        }
        finally {
            response.cancel(true);
        }
    }

    private record FetchedResponse(int statusCode, HttpHeaders headers, InputStream stream, String errorBody)
            implements Closeable
    {
        @Override
        public void close()
        {
            closeQuietly(stream);
        }
    }

    private static class RetryAfterException
            extends TrinoException
    {
        private final Duration delay;

        public RetryAfterException(String message, HttpHeaders headers)
        {
            super(HOGLAKE_CATALOG_UNAVAILABLE, message);
            delay = retryAfter(headers);
        }

        private static Duration retryAfter(HttpHeaders headers)
        {
            return headers.firstValue("Retry-After")
                    .map(RetryAfterException::parseDelay)
                    .orElse(Duration.ZERO);
        }

        private static Duration parseDelay(String value)
        {
            try {
                return Duration.ofSeconds(Math.max(0, Long.parseLong(value.trim())));
            }
            catch (NumberFormatException ignored) {
                try {
                    Duration delay = Duration.between(Instant.now(), ZonedDateTime.parse(value.trim(), RFC_1123_DATE_TIME).toInstant());
                    if (!delay.isNegative()) {
                        return delay;
                    }
                }
                catch (DateTimeParseException ignoredDate) {
                    // Invalid hints fall back to the normal recovery backoff.
                }
                return Duration.ZERO;
            }
        }
    }

    /**
     * Shared scan {@code include} capability state across transactions for one catalog.
     */
    public static final class ScanIncludeCapabilities
    {
        private final ScanIncludeSupport columnStatsSupport;
        private final ScanIncludeSupport splitOffsetsSupport;

        public ScanIncludeCapabilities(String catalog)
        {
            this(catalog, Ticker.systemTicker());
        }

        @VisibleForTesting
        public ScanIncludeCapabilities(String catalog, Ticker ticker)
        {
            requireNonNull(catalog, "catalog is null");
            requireNonNull(ticker, "ticker is null");
            this.columnStatsSupport = new ScanIncludeSupport(catalog, COLUMN_STATS, ticker);
            this.splitOffsetsSupport = new ScanIncludeSupport(catalog, SPLIT_OFFSETS, ticker);
        }

        private ScanIncludeSupport columnStatsSupport()
        {
            return columnStatsSupport;
        }

        private ScanIncludeSupport splitOffsetsSupport()
        {
            return splitOffsetsSupport;
        }
    }

    /**
     * Whether this client's catalog accepts one optional scan include
     * value. A refusal is trusted for {@link #REJECTED_INCLUDE_RETENTION};
     * each change of belief is logged once.
     */
    private static final class ScanIncludeSupport
    {
        private final String catalog;
        private final String value;
        private final Ticker ticker;
        // Written under this object's lock; rejectedAt is written before
        // rejected, so a reader seeing rejected also sees its time.
        private volatile boolean rejected;
        private volatile long rejectedAt;

        private ScanIncludeSupport(String catalog, String value, Ticker ticker)
        {
            this.catalog = requireNonNull(catalog, "catalog is null");
            this.value = requireNonNull(value, "value is null");
            this.ticker = requireNonNull(ticker, "ticker is null");
        }

        public boolean shouldRequest()
        {
            return !rejected || ticker.read() - rejectedAt >= REJECTED_INCLUDE_RETENTION.toNanos();
        }

        public synchronized void markRejected()
        {
            rejectedAt = ticker.read();
            if (!rejected) {
                rejected = true;
                log.info("Hoglake catalog '%s' does not support scan include=%s; planning without it, and asking again after %s minutes", catalog, value, REJECTED_INCLUDE_RETENTION.toMinutes());
            }
        }

        public void markAccepted()
        {
            if (!rejected) {
                return;
            }
            synchronized (this) {
                if (rejected) {
                    rejected = false;
                    log.info("Hoglake catalog '%s' now supports scan include=%s; planning with it again", catalog, value);
                }
            }
        }
    }

    private TrinoException catalogNotFound()
    {
        return new TrinoException(
                HOGLAKE_CATALOG_NOT_FOUND,
                "hoglake catalog '" + catalog + "' not found (check the hoglake.catalog property)");
    }

    private String catalogPath(String suffix)
    {
        // A local-only client never builds an ordinary route, so a fallback to federation cannot exist.
        String prefix = localOnly ? LOCAL_ONLY_PREFIX : "/v1";
        return prefix + "/catalogs/" + encode(catalog) + suffix;
    }

    private String namespacePath(String namespace, String suffix)
    {
        return catalogPath("/namespaces/" + encode(namespace) + suffix);
    }

    private String tablePath(String namespace, String table, String suffix)
    {
        return namespacePath(namespace, "/tables/" + encode(table) + suffix);
    }

    private String viewPath(String namespace, String view, String suffix)
    {
        return namespacePath(namespace, "/views/" + encode(view) + suffix);
    }

    private static String encode(String segment)
    {
        return URLEncoder.encode(segment, UTF_8).replace("+", "%20");
    }
}
