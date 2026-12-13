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
package io.trino.plugin.hoglake;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.filesystem.cache.SplitAffinityProvider;
import io.trino.plugin.hoglake.HoglakeReadSessionContext.StorageGrant;
import io.trino.plugin.hoglake.HoglakeReadSessionContext.StorageSession;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.plugin.hoglake.rest.HoglakeTokenSource;
import io.trino.spi.ErrorCode;
import io.trino.spi.PageSorter;
import io.trino.spi.RefreshType;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.BeginTableExecuteResult;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorAnalyzeMetadata;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorOutputMetadata;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorPageSinkId;
import io.trino.spi.connector.ConnectorPageSinkProvider;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableExecuteHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableLayout;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorWritableTableHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.connector.JoinApplicationResult;
import io.trino.spi.connector.JoinStatistics;
import io.trino.spi.connector.JoinType;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SampleApplicationResult;
import io.trino.spi.connector.SampleType;
import io.trino.spi.connector.SaveMode;
import io.trino.spi.connector.SchemaNotFoundException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.connector.SortItem;
import io.trino.spi.connector.TableColumnsMetadata;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.TableScanRedirectApplicationResult;
import io.trino.spi.connector.TopNApplicationResult;
import io.trino.spi.connector.ViewNotFoundException;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.PrincipalType;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.statistics.TableStatisticsMetadata;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarcharType;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.filesystem.s3.S3FileSystemConstants.EXTRA_CREDENTIALS_ACCESS_KEY_PROPERTY;
import static io.trino.filesystem.s3.S3FileSystemConstants.EXTRA_CREDENTIALS_EXCLUSIVE_CREATE_PROPERTY;
import static io.trino.filesystem.s3.S3FileSystemConstants.EXTRA_CREDENTIALS_SECRET_KEY_PROPERTY;
import static io.trino.filesystem.s3.S3FileSystemConstants.EXTRA_CREDENTIALS_SESSION_TOKEN_PROPERTY;
import static io.trino.spi.StandardErrorCode.ALREADY_EXISTS;
import static io.trino.spi.StandardErrorCode.CONSTRAINT_VIOLATION;
import static io.trino.spi.StandardErrorCode.INVALID_COLUMN_REFERENCE;
import static io.trino.spi.StandardErrorCode.NOT_FOUND;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static io.trino.spi.StandardErrorCode.TABLE_ALREADY_EXISTS;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Comparator.comparing;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

/**
 * Dedicated local table read path backed by offline read session verification.
 * Each transaction uses only the caller's verified JWT and AWS session credentials.
 * Every metadata and pinned scan request uses Hoglake's local-only routes, so a remote
 * schema is never relayed, even one whose name collides with a local namespace.
 */
final class HoglakeDedicatedReadPath
        implements AutoCloseable
{
    private static final String AUTHORITY_DENIED = "Dedicated Hoglake read session authority is invalid or unavailable";
    private static final String TARGET_DENIED = "Dedicated Hoglake read session does not allow this storage target";
    private static final String REQUEST_DENIED = "Dedicated Hoglake read session does not allow this request";
    private static final String LOCAL_TABLE_DENIED = "Dedicated Hoglake local read requires a valid pinned local table";

    private static final String DISCOVERY_FAILED = "Hoglake read session metadata request failed";
    private static final String REMOTE_TABLE_DENIED = "Hoglake read session requires a valid pinned table of its own team schema";
    private static final Pattern TEAM_SCHEMA_ANY = Pattern.compile("team_[0-9]+");
    private static final Pattern LOCAL_TEAM_SCHEMA_ANY = Pattern.compile("local_team_[0-9]+");
    private static final Pattern NAMESPACES_ROUTE = Pattern.compile("/namespaces");
    private static final Pattern NAMESPACE_ROUTE = Pattern.compile("/namespaces/([^/]+)");
    private static final Pattern TABLES_ROUTE = Pattern.compile("/namespaces/([^/]+)/tables");
    private static final Pattern TABLE_ROUTE = Pattern.compile("/namespaces/([^/]+)/tables/([^/]+)");
    private static final Pattern SCAN_ROUTE = Pattern.compile("/namespaces/([^/]+)/tables/([^/]+)/scan");
    private static final Pattern COMMIT_ROUTE = Pattern.compile("/namespaces/([^/]+)/tables/([^/]+)/commit");
    private static final Pattern ALTER_ROUTE = Pattern.compile("/namespaces/([^/]+)/tables/([^/]+)/alter");
    private static final Pattern TRUNCATE_ROUTE = Pattern.compile("/namespaces/([^/]+)/tables/([^/]+)/truncate");
    private static final Pattern VIEWS_ROUTE = Pattern.compile("/namespaces/([^/]+)/views");
    private static final Pattern VIEW_ROUTE = Pattern.compile("/namespaces/([^/]+)/views/([^/]+)");
    private static final Pattern VIEW_RENAME_ROUTE = Pattern.compile("/namespaces/([^/]+)/views/([^/]+)/rename");
    private static final Pattern NON_NEGATIVE_INTEGER = Pattern.compile("0|[1-9][0-9]*");
    private static final Pattern POSITIVE_INTEGER = Pattern.compile("[1-9][0-9]*");
    private static final int MAX_STATS_FIELDS = HoglakeClient.MAX_PINNED_STATS_FIELDS;
    private static final Set<String> ALLOWED_PINNED_INCLUDES = ImmutableSet.of(
            "column_stats",
            "split_offsets",
            "column_stats,split_offsets",
            "split_offsets,column_stats");
    private static final ObjectMapper FRAGMENT_MAPPER = new ObjectMapper();

    private final HoglakeReadSessionVerifier verifier;
    private final Scope scope;
    private final String baseUri;
    private final String basePath;
    private final Duration requestTimeout;
    private final HttpClient httpClient;
    private final DedicatedSessionFileSystemFactory sessionFileSystems;
    private final HoglakeParquetFooterCache footerCache;
    private final ConnectorSplitManager splitManager;
    private final ConnectorPageSourceProvider pageSourceProvider;
    private final ConnectorPageSinkProvider pageSinkProvider;
    private final Map<ConnectorTransactionHandle, Reader> readers = new ConcurrentHashMap<>();
    private final Set<ConnectorTransactionHandle> nonAutoCommitTransactions = ConcurrentHashMap.newKeySet();
    private final Cache<ScanCapabilityKey, HoglakeClient.ScanIncludeCapabilities> scanIncludeCapabilities = EvictableCacheBuilder.newBuilder()
            .maximumSize(4096)
            .build();

    HoglakeDedicatedReadPath(URI baseUri, Duration requestTimeout, HoglakeReadSessionVerifier verifier, TrinoFileSystemFactory fileSystemFactory)
    {
        this(baseUri, requestTimeout, verifier, fileSystemFactory, Scope.Mode.LOCAL_ONLY, ImmutableSet.of(), false, "unknown", null, null);
    }

    /**
     * The same read session on the relayed routes of its own team schema. Every file must be
     * inside a grant of one of {@code remoteTargets}; a local table is refused.
     */
    static HoglakeDedicatedReadPath forRemoteTeamSchema(
            URI baseUri,
            Duration requestTimeout,
            HoglakeReadSessionVerifier verifier,
            TrinoFileSystemFactory fileSystemFactory,
            Set<String> remoteTargets)
    {
        return forRemoteTeamSchema(baseUri, requestTimeout, verifier, fileSystemFactory, remoteTargets, null);
    }

    static HoglakeDedicatedReadPath forRemoteTeamSchema(
            URI baseUri,
            Duration requestTimeout,
            HoglakeReadSessionVerifier verifier,
            TrinoFileSystemFactory fileSystemFactory,
            Set<String> remoteTargets,
            HoglakeParquetPrefetchExecutor prefetchExecutor)
    {
        if (remoteTargets == null || remoteTargets.size() != 2) {
            throw new IllegalArgumentException("Invalid Hoglake read session configuration");
        }
        return new HoglakeDedicatedReadPath(baseUri, requestTimeout, verifier, fileSystemFactory, Scope.Mode.REMOTE_ONLY, remoteTargets, false, "unknown", null, prefetchExecutor);
    }

    /**
     * Combined read session on the shared catalog: the caller's own team schema uses the relayed
     * remote routes and {@code remoteTargets} grants; non-reserved local schemas use local-only
     * routes and the primary-catalog grant. Other reserved schemas are absent with no fallback.
     */
    static HoglakeDedicatedReadPath forSharedReadSession(
            URI baseUri,
            Duration requestTimeout,
            HoglakeReadSessionVerifier verifier,
            TrinoFileSystemFactory fileSystemFactory,
            Set<String> remoteTargets)
    {
        return forSharedReadSession(baseUri, requestTimeout, verifier, fileSystemFactory, remoteTargets, false, "unknown", null, null);
    }

    static HoglakeDedicatedReadPath forSharedReadSession(
            URI baseUri,
            Duration requestTimeout,
            HoglakeReadSessionVerifier verifier,
            TrinoFileSystemFactory fileSystemFactory,
            Set<String> remoteTargets,
            boolean localWrite,
            String trinoVersion,
            PageSorter pageSorter)
    {
        return forSharedReadSession(baseUri, requestTimeout, verifier, fileSystemFactory, remoteTargets, localWrite, trinoVersion, pageSorter, null);
    }

    static HoglakeDedicatedReadPath forSharedReadSession(
            URI baseUri,
            Duration requestTimeout,
            HoglakeReadSessionVerifier verifier,
            TrinoFileSystemFactory fileSystemFactory,
            Set<String> remoteTargets,
            boolean localWrite,
            String trinoVersion,
            PageSorter pageSorter,
            HoglakeParquetPrefetchExecutor prefetchExecutor)
    {
        if (remoteTargets == null || remoteTargets.size() != 2) {
            throw new IllegalArgumentException("Invalid Hoglake read session configuration");
        }
        return new HoglakeDedicatedReadPath(
                baseUri,
                requestTimeout,
                verifier,
                fileSystemFactory,
                Scope.Mode.COMBINED,
                remoteTargets,
                localWrite,
                trinoVersion == null ? "unknown" : trinoVersion,
                pageSorter,
                prefetchExecutor);
    }

    private HoglakeDedicatedReadPath(
            URI baseUri,
            Duration requestTimeout,
            HoglakeReadSessionVerifier verifier,
            TrinoFileSystemFactory fileSystemFactory,
            Scope.Mode mode,
            Set<String> remoteTargets,
            boolean localWrite,
            String trinoVersion,
            PageSorter pageSorter,
            HoglakeParquetPrefetchExecutor prefetchExecutor)
    {
        this.scope = new Scope(mode, remoteTargets, localWrite);
        this.verifier = requireNonNull(verifier, "verifier is null");
        this.baseUri = HoglakeClient.validateBaseUri(requireNonNull(baseUri, "baseUri is null").toASCIIString()).toString();
        String path = URI.create(this.baseUri).getRawPath();
        this.basePath = path == null ? "" : path;
        this.requestTimeout = requireNonNull(requestTimeout, "requestTimeout is null");
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        this.sessionFileSystems = new DedicatedSessionFileSystemFactory(
                verifier,
                requireNonNull(fileSystemFactory, "fileSystemFactory is null"),
                scope);
        this.splitManager = new DedicatedSplitManager();
        this.footerCache = new HoglakeParquetFooterCache(
                HoglakeParquetFooterCache.defaultCallerScopedMaxSize(),
                HoglakeParquetFooterCache.DEFAULT_CALLER_SCOPED_TTL);
        // No shared data cache; parsed footers are isolated by the caller's verified storage session.
        this.pageSourceProvider = new DedicatedPageSourceProvider(
                verifier,
                new HoglakePageSourceProvider(sessionFileSystems, footerCache, prefetchExecutor),
                sessionFileSystems,
                scope);
        this.pageSinkProvider = new DedicatedPageSinkProvider(
                verifier,
                new HoglakePageSinkProvider(sessionFileSystems, trinoVersion, pageSorter),
                scope);
    }

    boolean localWritesEnabled()
    {
        return scope.localWrite();
    }

    void markNonAutoCommit(ConnectorTransactionHandle transaction)
    {
        nonAutoCommitTransactions.add(requireNonNull(transaction, "transaction is null"));
    }

    ConnectorMetadata metadata(ConnectorSession session, ConnectorTransactionHandle transaction)
    {
        return metadata(session, transaction, !nonAutoCommitTransactions.contains(transaction));
    }

    ConnectorMetadata metadata(ConnectorSession session, ConnectorTransactionHandle transaction, boolean autoCommit)
    {
        reader(session, transaction);
        return new DedicatedMetadata(transaction, autoCommit);
    }

    ConnectorSplitManager splitManager()
    {
        return splitManager;
    }

    ConnectorPageSourceProvider pageSourceProvider()
    {
        return pageSourceProvider;
    }

    ConnectorPageSinkProvider pageSinkProvider()
    {
        return pageSinkProvider;
    }

    TrinoFileSystemFactory sessionFileSystems()
    {
        return sessionFileSystems;
    }

    HoglakeClient.RouteGuard routeGuard(String verifiedCatalog)
    {
        return createRouteGuard(basePath, verifiedCatalog);
    }

    /**
     * Translate S3 access denial exceptions into a redacted permission error.
     */
    static RuntimeException storageDenial(RuntimeException failure)
    {
        return HoglakeStorageRedaction.storageDenial(failure, TARGET_DENIED);
    }

    void end(ConnectorTransactionHandle transaction)
    {
        nonAutoCommitTransactions.remove(transaction);
        Reader reader = readers.remove(transaction);
        if (reader != null) {
            reader.close();
        }
    }

    @Override
    public void close()
    {
        readers.clear();
        footerCache.invalidateAll();
        httpClient.shutdownNow();
    }

    private Reader reader(ConnectorSession session, ConnectorTransactionHandle transaction)
    {
        HoglakeReadSessionContext context = verifier.verify(session);
        Reader reader = readers.computeIfAbsent(transaction, _ -> newReader(context));
        if (!reader.token().equals(context.token())) {
            throw authorityDenied();
        }
        return reader;
    }

    private Reader newReader(HoglakeReadSessionContext context)
    {
        Optional<HoglakeClient> remoteClient = scope.supportsRemote()
                ? Optional.of(new HoglakeClient(
                baseUri,
                context.catalog(),
                requestTimeout,
                new HoglakeTokenSource.Fixed(context.token()),
                httpClient,
                createRemoteRouteGuard(basePath, context.catalog(), scope.teamSchemas(context)),
                false,
                scanCapabilities(context.catalog(), false)))
                : Optional.empty();
        // Local-only routes: Hoglake reads only the caller's own local warehouse and never relays a
        // remote schema. A missing name is ordinary absence. An answer without the marker is refused.
        boolean allowWrites = scope.localWrite() && context.writable();
        Optional<HoglakeClient> localClient = scope.supportsLocal()
                ? Optional.of(new HoglakeClient(
                baseUri,
                context.catalog(),
                requestTimeout,
                new HoglakeTokenSource.Fixed(context.token()),
                httpClient,
                createRouteGuard(basePath, context.catalog(), allowWrites, Optional.of(scope.localTeamSchemas(context))),
                true,
                scanCapabilities(context.catalog(), true)))
                : Optional.empty();
        return new Reader(context.token(), context, remoteClient, localClient, new ConcurrentHashMap<>(), new ConcurrentHashMap<>(), scope);
    }

    private HoglakeClient.ScanIncludeCapabilities scanCapabilities(String catalog, boolean localOnly)
    {
        return uncheckedCacheGet(
                scanIncludeCapabilities,
                new ScanCapabilityKey(catalog, localOnly),
                () -> new HoglakeClient.ScanIncludeCapabilities(catalog));
    }

    private record ScanCapabilityKey(String catalog, boolean localOnly) {}

    /**
     * The four relayed routes of one team schema, and nothing else: the schema, its table
     * list, a table, and a pinned scan. No route takes any other query.
     */
    static HoglakeClient.RouteGuard createRemoteRouteGuard(String basePath, String verifiedCatalog, String teamSchema)
    {
        return createRemoteRouteGuard(basePath, verifiedCatalog, ImmutableSet.of(requireNonNull(teamSchema, "teamSchema is null")));
    }

    static HoglakeClient.RouteGuard createRemoteRouteGuard(String basePath, String verifiedCatalog, Set<String> teamSchemas)
    {
        requireNonNull(basePath, "basePath is null");
        requireNonNull(verifiedCatalog, "verifiedCatalog is null");
        Set<String> allowedTeamSchemas = ImmutableSet.copyOf(requireNonNull(teamSchemas, "teamSchemas is null"));
        String catalogPath = basePath + "/v1/catalogs/" + verifiedCatalog;
        return (method, uri) -> {
            if (!"GET".equals(method) || uri == null || uri.getRawFragment() != null) {
                throw requestDenied();
            }
            String rawPath = uri.getRawPath();
            if (rawPath == null || !rawPath.startsWith(catalogPath)) {
                throw requestDenied();
            }
            String suffix = rawPath.substring(catalogPath.length());
            String rawQuery = uri.getRawQuery();

            Matcher namespaceMatch = NAMESPACE_ROUTE.matcher(suffix);
            Matcher tablesMatch = TABLES_ROUTE.matcher(suffix);
            Matcher tableMatch = TABLE_ROUTE.matcher(suffix);
            Matcher scanMatch = SCAN_ROUTE.matcher(suffix);
            if (namespaceMatch.matches() || tablesMatch.matches()) {
                Matcher match = namespaceMatch.matches() ? namespaceMatch : tablesMatch;
                if (!allowedTeamSchemas.contains(match.group(1)) || rawQuery != null) {
                    throw requestDenied();
                }
                return;
            }
            if (tableMatch.matches()) {
                if (!allowedTeamSchemas.contains(tableMatch.group(1)) || !isValidSegment(tableMatch.group(2)) || !isValidOptionalTotalsQuery(rawQuery)) {
                    throw requestDenied();
                }
                return;
            }
            if (scanMatch.matches()) {
                if (!allowedTeamSchemas.contains(scanMatch.group(1)) || !isValidSegment(scanMatch.group(2)) || !isValidPinnedScanQuery(rawQuery)) {
                    throw requestDenied();
                }
                return;
            }
            throw requestDenied();
        };
    }

    static HoglakeClient.RouteGuard createRouteGuard(String basePath, String verifiedCatalog)
    {
        return createRouteGuard(basePath, verifiedCatalog, false, Optional.empty());
    }

    static HoglakeClient.RouteGuard createRouteGuard(String basePath, String verifiedCatalog, boolean allowWrites)
    {
        return createRouteGuard(basePath, verifiedCatalog, allowWrites, Optional.empty());
    }

    static HoglakeClient.RouteGuard createRouteGuard(
            String basePath,
            String verifiedCatalog,
            boolean allowWrites,
            Optional<Set<String>> allowedLocalTeamSchemas)
    {
        requireNonNull(basePath, "basePath is null");
        requireNonNull(verifiedCatalog, "verifiedCatalog is null");
        requireNonNull(allowedLocalTeamSchemas, "allowedLocalTeamSchemas is null");
        Optional<Set<String>> allowedLocalTeamSchema = allowedLocalTeamSchemas.map(ImmutableSet::copyOf);
        // Only the local-only routes. An ordinary route, which a remote schema can relay, is denied.
        String catalogPath = basePath + HoglakeClient.LOCAL_ONLY_PREFIX + "/catalogs/" + verifiedCatalog;
        return (method, uri) -> {
            if (uri == null || uri.getRawFragment() != null) {
                throw requestDenied();
            }
            String rawPath = uri.getRawPath();
            if (rawPath == null || !rawPath.startsWith(catalogPath)) {
                throw requestDenied();
            }
            String suffix = rawPath.substring(catalogPath.length());
            String rawQuery = uri.getRawQuery();

            if ("GET".equals(method)) {
                if (NAMESPACES_ROUTE.matcher(suffix).matches()) {
                    if (!isValidOptionalAfterQuery(rawQuery)) {
                        throw requestDenied();
                    }
                    return;
                }

                Matcher namespaceMatch = NAMESPACE_ROUTE.matcher(suffix);
                if (namespaceMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(namespaceMatch.group(1), allowedLocalTeamSchema) || rawQuery != null) {
                        throw requestDenied();
                    }
                    return;
                }

                Matcher tablesMatch = TABLES_ROUTE.matcher(suffix);
                if (tablesMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(tablesMatch.group(1), allowedLocalTeamSchema) || !isValidOptionalAfterQuery(rawQuery)) {
                        throw requestDenied();
                    }
                    return;
                }

                Matcher tableMatch = TABLE_ROUTE.matcher(suffix);
                if (tableMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(tableMatch.group(1), allowedLocalTeamSchema) || !isValidSegment(tableMatch.group(2)) || !isValidOptionalTotalsQuery(rawQuery)) {
                        throw requestDenied();
                    }
                    return;
                }

                Matcher scanMatch = SCAN_ROUTE.matcher(suffix);
                if (scanMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(scanMatch.group(1), allowedLocalTeamSchema) || !isValidSegment(scanMatch.group(2)) || !isValidPinnedScanQuery(rawQuery, false)) {
                        throw requestDenied();
                    }
                    return;
                }

                Matcher viewsMatch = VIEWS_ROUTE.matcher(suffix);
                if (viewsMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(viewsMatch.group(1), allowedLocalTeamSchema) || !isValidOptionalAfterQuery(rawQuery)) {
                        throw requestDenied();
                    }
                    return;
                }

                Matcher viewMatch = VIEW_ROUTE.matcher(suffix);
                if (viewMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(viewMatch.group(1), allowedLocalTeamSchema) || !isValidSegment(viewMatch.group(2)) || rawQuery != null) {
                        throw requestDenied();
                    }
                    return;
                }

                throw requestDenied();
            }

            if (!allowWrites) {
                throw requestDenied();
            }

            if ("POST".equals(method)) {
                if (NAMESPACES_ROUTE.matcher(suffix).matches()) {
                    if (rawQuery != null) {
                        throw requestDenied();
                    }
                    return;
                }
                Matcher tablesMatch = TABLES_ROUTE.matcher(suffix);
                if (tablesMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(tablesMatch.group(1), allowedLocalTeamSchema) || rawQuery != null) {
                        throw requestDenied();
                    }
                    return;
                }
                Matcher commitMatch = COMMIT_ROUTE.matcher(suffix);
                if (commitMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(commitMatch.group(1), allowedLocalTeamSchema) || !isValidSegment(commitMatch.group(2)) || rawQuery != null) {
                        throw requestDenied();
                    }
                    return;
                }
                Matcher alterMatch = ALTER_ROUTE.matcher(suffix);
                if (alterMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(alterMatch.group(1), allowedLocalTeamSchema) || !isValidSegment(alterMatch.group(2)) || rawQuery != null) {
                        throw requestDenied();
                    }
                    return;
                }
                Matcher truncateMatch = TRUNCATE_ROUTE.matcher(suffix);
                if (truncateMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(truncateMatch.group(1), allowedLocalTeamSchema) || !isValidSegment(truncateMatch.group(2)) || rawQuery != null) {
                        throw requestDenied();
                    }
                    return;
                }
                Matcher viewsMatch = VIEWS_ROUTE.matcher(suffix);
                if (viewsMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(viewsMatch.group(1), allowedLocalTeamSchema) || rawQuery != null) {
                        throw requestDenied();
                    }
                    return;
                }
                Matcher viewRenameMatch = VIEW_RENAME_ROUTE.matcher(suffix);
                if (viewRenameMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(viewRenameMatch.group(1), allowedLocalTeamSchema) || !isValidSegment(viewRenameMatch.group(2)) || rawQuery != null) {
                        throw requestDenied();
                    }
                    return;
                }
                throw requestDenied();
            }

            if ("DELETE".equals(method)) {
                Matcher namespaceMatch = NAMESPACE_ROUTE.matcher(suffix);
                if (namespaceMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(namespaceMatch.group(1), allowedLocalTeamSchema)
                            || (allowedLocalTeamSchema.isPresent() && Scope.isProtectedSchema(decodePercentEncoded(namespaceMatch.group(1))))
                            || !isValidSinglePositiveIntQuery(rawQuery, "namespace_id")) {
                        throw requestDenied();
                    }
                    return;
                }
                Matcher tableMatch = TABLE_ROUTE.matcher(suffix);
                if (tableMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(tableMatch.group(1), allowedLocalTeamSchema) || !isValidSegment(tableMatch.group(2)) || !isValidSingleUuidQuery(rawQuery, "table_uuid")) {
                        throw requestDenied();
                    }
                    return;
                }
                Matcher viewMatch = VIEW_ROUTE.matcher(suffix);
                if (viewMatch.matches()) {
                    if (!isAllowedLocalNamespaceSegment(viewMatch.group(1), allowedLocalTeamSchema)
                            || !isValidSegment(viewMatch.group(2))
                            || (rawQuery != null && !isValidSingleUuidQuery(rawQuery, "view_uuid"))) {
                        throw requestDenied();
                    }
                    return;
                }
                throw requestDenied();
            }

            throw requestDenied();
        };
    }

    private static boolean isAllowedLocalNamespaceSegment(String segment, Optional<Set<String>> allowedLocalTeamSchema)
    {
        if (!isValidSegment(segment)) {
            return false;
        }
        if (allowedLocalTeamSchema.isEmpty()) {
            return true;
        }
        String decoded = decodePercentEncoded(segment);
        if (decoded == null) {
            return false;
        }
        return !Scope.isProtectedSchema(decoded) || allowedLocalTeamSchema.orElseThrow().contains(segment);
    }

    private static String decodePercentEncoded(String segment)
    {
        if (segment == null || segment.indexOf('%') < 0) {
            return segment;
        }
        byte[] buffer = new byte[segment.length()];
        int out = 0;
        for (int i = 0; i < segment.length(); i++) {
            char ch = segment.charAt(i);
            if (ch == '%') {
                if (i + 2 >= segment.length()) {
                    return null;
                }
                int hi = Character.digit(segment.charAt(i + 1), 16);
                int lo = Character.digit(segment.charAt(i + 2), 16);
                if (hi < 0 || lo < 0) {
                    return null;
                }
                buffer[out++] = (byte) ((hi << 4) | lo);
                i += 2;
            }
            else {
                if (ch > 0x7F) {
                    return null;
                }
                buffer[out++] = (byte) ch;
            }
        }
        return new String(buffer, 0, out, UTF_8);
    }

    private static boolean isValidOptionalAfterQuery(String rawQuery)
    {
        if (rawQuery == null) {
            return true;
        }
        return rawQuery.startsWith("after=") && rawQuery.length() > "after=".length() && !rawQuery.contains("&");
    }

    private static boolean isValidOptionalTotalsQuery(String rawQuery)
    {
        return rawQuery == null || "totals=true".equals(rawQuery);
    }

    private static boolean isValidSinglePositiveIntQuery(String rawQuery, String paramName)
    {
        if (rawQuery == null || rawQuery.contains("&")) {
            return false;
        }
        String prefix = paramName + "=";
        if (!rawQuery.startsWith(prefix)) {
            return false;
        }
        String value = rawQuery.substring(prefix.length());
        if (!POSITIVE_INTEGER.matcher(value).matches()) {
            return false;
        }
        try {
            return Long.parseLong(value) > 0;
        }
        catch (NumberFormatException _) {
            return false;
        }
    }

    private static boolean isValidSingleUuidQuery(String rawQuery, String paramName)
    {
        if (rawQuery == null || rawQuery.contains("&")) {
            return false;
        }
        String prefix = paramName + "=";
        if (!rawQuery.startsWith(prefix)) {
            return false;
        }
        return isCanonicalUuid(rawQuery.substring(prefix.length()));
    }

    private static boolean isValidSegment(String segment)
    {
        if (segment == null || segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
            return false;
        }
        String lower = segment.toLowerCase(ENGLISH);
        return !lower.contains("%2f") && !lower.contains("%5c");
    }

    static boolean isValidPinnedScanQuery(String rawQuery)
    {
        return isValidPinnedScanQuery(rawQuery, true);
    }

    private static boolean isValidPinnedScanQuery(String rawQuery, boolean allowPlanningIncludes)
    {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return false;
        }
        String[] pairs = rawQuery.split("&", -1);
        if (pairs.length < 2 || pairs.length > (allowPlanningIncludes ? 4 : 2)) {
            return false;
        }
        String snapshotValue = null;
        String tableUuidValue = null;
        String includeValue = null;
        String statsFieldsValue = null;
        for (String pair : pairs) {
            int separator = pair.indexOf('=');
            if (separator <= 0 || separator >= pair.length() - 1) {
                return false;
            }
            String name = pair.substring(0, separator);
            String value = pair.substring(separator + 1);
            if (name.equals("snapshot")) {
                if (snapshotValue != null) {
                    return false;
                }
                snapshotValue = value;
            }
            else if (name.equals("table_uuid")) {
                if (tableUuidValue != null) {
                    return false;
                }
                tableUuidValue = value;
            }
            else if (allowPlanningIncludes && name.equals("include")) {
                if (includeValue != null) {
                    return false;
                }
                includeValue = value;
            }
            else if (allowPlanningIncludes && name.equals("stats_fields")) {
                if (statsFieldsValue != null) {
                    return false;
                }
                statsFieldsValue = value;
            }
            else {
                return false;
            }
        }
        if (snapshotValue == null || tableUuidValue == null) {
            return false;
        }
        if (!NON_NEGATIVE_INTEGER.matcher(snapshotValue).matches()) {
            return false;
        }
        try {
            if (Long.parseLong(snapshotValue) < 0) {
                return false;
            }
        }
        catch (NumberFormatException _) {
            return false;
        }
        if (!isCanonicalUuid(tableUuidValue)) {
            return false;
        }
        if (includeValue != null && !ALLOWED_PINNED_INCLUDES.contains(includeValue)) {
            return false;
        }
        if (statsFieldsValue != null) {
            boolean includesColumnStats = includeValue != null
                    && (includeValue.equals("column_stats")
                    || includeValue.equals("column_stats,split_offsets")
                    || includeValue.equals("split_offsets,column_stats"));
            if (!includesColumnStats || !isValidStatsFields(statsFieldsValue)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isValidStatsFields(String value)
    {
        String[] parts = value.split(",", -1);
        if (parts.length == 0 || parts.length > MAX_STATS_FIELDS) {
            return false;
        }
        Set<Long> seen = new HashSet<>();
        for (String part : parts) {
            if (!POSITIVE_INTEGER.matcher(part).matches()) {
                return false;
            }
            long fieldId;
            try {
                fieldId = Long.parseLong(part);
            }
            catch (NumberFormatException _) {
                return false;
            }
            if (fieldId <= 0 || !seen.add(fieldId)) {
                return false;
            }
        }
        return true;
    }

    private static boolean isCanonicalUuid(String value)
    {
        if (value == null || value.isEmpty()) {
            return false;
        }
        try {
            return UUID.fromString(value).toString().equals(value);
        }
        catch (IllegalArgumentException _) {
            return false;
        }
    }

    private static HoglakeTableHandle validateLocalTableHandle(ConnectorTableHandle table, Reader reader)
    {
        HoglakeTableHandle handle = reader.scope().validate(table, reader.context());
        HoglakeTableHandle pinned = reader.pinnedTables().get(handle.schemaTableName());
        if (pinned != null && (pinned.snapshotId() != handle.snapshotId()
                || !pinned.tableUuid().equals(handle.tableUuid())
                || pinned.remote() != handle.remote()
                || !pinned.storedNamespace().equals(handle.storedNamespace())
                || !pinned.storedTableName().equals(handle.storedTableName()))) {
            throw reader.scope().tableDenied(handle.remote());
        }
        return handle;
    }

    /**
     * What one read path reads. LOCAL_ONLY reads local tables under the primary-catalog grant.
     * REMOTE_ONLY reads the session's own team schema under {@code remoteTargets}.
     * COMBINED serves the session's own team schema on relayed routes and non-reserved schemas on
     * local-only routes, with strict grant isolation and no fallback between them.
     */
    private record Scope(Mode mode, Set<String> remoteTargets, boolean localWrite)
    {
        enum Mode
        {
            LOCAL_ONLY,
            REMOTE_ONLY,
            COMBINED,
        }

        private Scope
        {
            requireNonNull(mode, "mode is null");
            remoteTargets = ImmutableSet.copyOf(requireNonNull(remoteTargets, "remoteTargets is null"));
            if (localWrite && mode != Mode.COMBINED) {
                throw new IllegalArgumentException("Local writes require COMBINED shared read-session mode");
            }
        }

        boolean supportsRemote()
        {
            return mode == Mode.REMOTE_ONLY || mode == Mode.COMBINED;
        }

        boolean supportsLocal()
        {
            return mode == Mode.LOCAL_ONLY || mode == Mode.COMBINED;
        }

        boolean redactsDiscovery()
        {
            return mode != Mode.LOCAL_ONLY;
        }

        Set<String> teamSchemas(HoglakeReadSessionContext context)
        {
            ImmutableSet.Builder<String> schemas = ImmutableSet.builder();
            for (Long teamId : context.teamIds()) {
                schemas.add("team_" + teamId);
            }
            return schemas.build();
        }

        Set<String> localTeamSchemas(HoglakeReadSessionContext context)
        {
            ImmutableSet.Builder<String> schemas = ImmutableSet.builder();
            for (Long teamId : context.teamIds()) {
                schemas.add("local_team_" + teamId);
            }
            return schemas.build();
        }

        static boolean isReservedSchema(String schemaName)
        {
            if (schemaName == null) {
                return false;
            }
            String lower = schemaName.toLowerCase(ENGLISH);
            return lower.equals("posthog") || lower.equals("information_schema") || TEAM_SCHEMA_ANY.matcher(lower).matches();
        }

        /**
         * Whether the server's name for a namespace is the requested schema. Hoglake keeps the
         * case a name was created with and resolves names ignoring ASCII case, so its answer may
         * differ from Trino's lowercase name in ASCII case. A local team namespace must be spelled
         * exactly as requested: the route guard admits only the caller's own lowercase team
         * namespace, so another spelling is a namespace that does not exist, refused before
         * anything is uploaded for it.
         */
        static boolean answersRequestedSchema(String requested, String stored)
        {
            if (isProtectedSchema(requested)) {
                return requested.equals(stored);
            }
            return HoglakeMetadata.foldEquals(requested, stored);
        }

        static boolean isProtectedSchema(String schemaName)
        {
            if (schemaName == null) {
                return false;
            }
            return LOCAL_TEAM_SCHEMA_ANY.matcher(schemaName.toLowerCase(ENGLISH)).matches();
        }

        boolean isForeignLocalTeamSchema(String schemaName, HoglakeReadSessionContext context)
        {
            return isProtectedSchema(schemaName) && !localTeamSchemas(context).contains(schemaName);
        }

        boolean isAllowedLocalSchema(String schemaName, HoglakeReadSessionContext context)
        {
            if (schemaName == null || schemaName.isBlank() || !schemaName.equals(schemaName.toLowerCase(ENGLISH))) {
                return false;
            }
            if (isForeignLocalTeamSchema(schemaName, context)) {
                return false;
            }
            return mode != Mode.COMBINED || !isReservedSchema(schemaName);
        }

        StorageGrant requireLocalWrite(HoglakeReadSessionContext context, String schemaName, boolean schemaLifecycle)
        {
            if (!localWrite || !context.writable()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake session does not allow local writes");
            }
            if (schemaName == null || schemaName.isBlank() || !schemaName.equals(schemaName.toLowerCase(ENGLISH))) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake local write requires a lowercase schema name");
            }
            if (isReservedSchema(schemaName)) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake reserved schema is read-only");
            }
            if (schemaLifecycle && isProtectedSchema(schemaName)) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake default team schema cannot be created or dropped");
            }
            if (isForeignLocalTeamSchema(schemaName, context)) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake local team schema belongs to another team");
            }
            return context.primaryWritePrefixGrant()
                    .orElseThrow(() -> new TrinoException(PERMISSION_DENIED, "Hoglake session has no writable primary storage prefix"));
        }

        Optional<Boolean> resolveRemote(String schemaName, HoglakeReadSessionContext context)
        {
            if (schemaName == null || schemaName.isBlank() || !schemaName.equals(schemaName.toLowerCase(ENGLISH))) {
                return Optional.empty();
            }
            return switch (mode) {
                case LOCAL_ONLY -> isForeignLocalTeamSchema(schemaName, context) ? Optional.empty() : Optional.of(false);
                case REMOTE_ONLY -> teamSchemas(context).contains(schemaName) ? Optional.of(true) : Optional.empty();
                case COMBINED -> {
                    if (teamSchemas(context).contains(schemaName)) {
                        yield Optional.of(true);
                    }
                    if (isReservedSchema(schemaName) || isForeignLocalTeamSchema(schemaName, context)) {
                        yield Optional.empty();
                    }
                    yield Optional.of(false);
                }
            };
        }

        TrinoException listingDenied()
        {
            return supportsRemote()
                    ? new TrinoException(NOT_SUPPORTED, "Hoglake read session does not support this listing")
                    : HoglakeDedicatedReadPath.listingDenied();
        }

        TrinoException tableDenied(boolean remote)
        {
            return remote && supportsRemote() ? new TrinoException(PERMISSION_DENIED, REMOTE_TABLE_DENIED) : localTableDenied();
        }

        void requireLocation(HoglakeReadSessionContext context, String location, boolean remote)
        {
            String region = context.storage().region();
            if (!remote) {
                if (!supportsLocal()) {
                    throw targetDenied();
                }
                context.requireStorageLocation(context.catalog(), location, region);
                return;
            }
            if (!supportsRemote()) {
                throw targetDenied();
            }
            for (String target : remoteTargets) {
                if (context.allowsStorageLocation(target, location, region)) {
                    return;
                }
            }
            throw targetDenied();
        }

        void requireAnyConfiguredLocation(HoglakeReadSessionContext context, String location)
        {
            String region = context.storage().region();
            if (supportsLocal() && context.allowsStorageLocation(context.catalog(), location, region)) {
                return;
            }
            if (supportsRemote()) {
                for (String target : remoteTargets) {
                    if (context.allowsStorageLocation(target, location, region)) {
                        return;
                    }
                }
            }
            throw targetDenied();
        }

        HoglakeTableHandle validate(ConnectorTableHandle table, HoglakeReadSessionContext context)
        {
            if (!(table instanceof HoglakeTableHandle handle)) {
                throw tableDenied(mode == Mode.REMOTE_ONLY);
            }
            boolean validMode = handle.remote()
                    ? supportsRemote() && teamSchemas(context).contains(handle.schemaName())
                    : supportsLocal() && isAllowedLocalSchema(handle.schemaName(), context);
            if (!validMode
                    || handle.snapshotId() < 0
                    || !isCanonicalUuid(handle.tableUuid())
                    || !handle.stagedFiles().isEmpty()
                    || !handle.stagedDeletes().isEmpty()) {
                throw tableDenied(handle.remote());
            }
            return handle;
        }
    }

    private static final SplitAffinityProvider NOOP_AFFINITY = new NoopSplitAffinityProvider();

    private static List<HoglakeSplit> toLocalSplits(List<HoglakeDtos.ScanFile> scanFiles, long maxSplitSize)
    {
        long effectiveMaxSplitSize = HoglakeSplitManager.effectiveMaxSplitSize(scanFiles, maxSplitSize);
        int fileCount = scanFiles.size();
        ImmutableList.Builder<HoglakeSplit> splits = ImmutableList.builder();
        for (HoglakeDtos.ScanFile file : scanFiles) {
            HoglakeDtos.DataFile dataFile = file.dataFile();
            OptionalLong footerSize = dataFile.footerSize() == null ? OptionalLong.empty() : OptionalLong.of(dataFile.footerSize());
            HoglakeDtos.DeleteFile deleteFile = file.deleteFile();
            Optional<String> deletePath = deleteFile == null ? Optional.empty() : Optional.of(deleteFile.path());
            long deleteCount = deleteFile == null ? 0 : deleteFile.deleteCount();
            Optional<String> deleteFormat = deleteFile == null ? Optional.empty() : Optional.ofNullable(deleteFile.fileFormat());
            OptionalLong deleteFileSizeBytes = deleteFile == null || deleteFile.fileSizeBytes() <= 0
                    ? OptionalLong.empty()
                    : OptionalLong.of(deleteFile.fileSizeBytes());

            // Leave recordCount negative so count queries always read the Parquet file.
            HoglakeSplit wholeFile = new HoglakeSplit(
                    dataFile.dataFileId(),
                    dataFile.path(),
                    dataFile.fileSizeBytes(),
                    -1,
                    deletePath,
                    deleteCount,
                    deleteFormat,
                    deleteFileSizeBytes,
                    0,
                    dataFile.fileSizeBytes(),
                    SplitWeight.standard(),
                    footerSize,
                    Optional.empty());
            long fileSizeBytes = dataFile.fileSizeBytes();
            long fileMaxSplitSize = HoglakeSplitManager.fileMaxSplitSize(file, maxSplitSize, effectiveMaxSplitSize);
            if (fileSizeBytes <= fileMaxSplitSize) {
                splits.add(wholeFile.withRange(
                        0,
                        fileSizeBytes,
                        HoglakeSplitManager.splitWeight(fileSizeBytes, fileMaxSplitSize),
                        HoglakeSplitManager.splitAffinityKey(NOOP_AFFINITY, dataFile.path(), 0, fileSizeBytes, fileCount)));
                continue;
            }
            for (HoglakeSplitManager.ByteRange range : HoglakeSplitManager.planRanges(fileSizeBytes, footerSize, dataFile.splitOffsets(), fileMaxSplitSize)) {
                splits.add(wholeFile.withRange(
                        range.start(),
                        range.length(),
                        HoglakeSplitManager.splitWeight(range.length(), fileMaxSplitSize),
                        HoglakeSplitManager.splitAffinityKey(NOOP_AFFINITY, dataFile.path(), range.start(), range.length(), fileCount)));
            }
        }
        return splits.build();
    }

    private static HoglakeSplit stripMetadataCount(HoglakeSplit split)
    {
        if (split.recordCount() < 0 && split.affinityKey().isEmpty()) {
            return split;
        }
        return new HoglakeSplit(
                split.dataFileId(),
                split.path(),
                split.fileSizeBytes(),
                -1,
                split.deleteFilePath(),
                split.deleteCount(),
                split.deleteFileFormat(),
                split.deleteFileSizeBytes(),
                split.start(),
                split.length(),
                split.splitWeight(),
                split.footerSize(),
                Optional.empty());
    }

    private static HoglakeTableHandle stripMetadataCount(HoglakeTableHandle handle)
    {
        if (!handle.countOnly() && handle.recordCount().isEmpty()) {
            return handle;
        }
        return new HoglakeTableHandle(
                handle.schemaName(),
                handle.tableName(),
                handle.snapshotId(),
                handle.tableUuid(),
                handle.columns(),
                handle.constraint(),
                ImmutableList.of(),
                ImmutableList.of(),
                false,
                OptionalLong.empty(),
                handle.remote(),
                handle.storedNamespace(),
                handle.storedTableName());
    }

    private static HoglakeColumnHandle toColumnHandle(HoglakeDtos.Column column)
    {
        try {
            return HoglakeMetadata.toColumnHandle(column);
        }
        catch (RuntimeException _) {
            throw new TrinoException(NOT_SUPPORTED, "Dedicated Hoglake column metadata is not supported");
        }
    }

    private static TrinoException authorityDenied()
    {
        return new TrinoException(PERMISSION_DENIED, AUTHORITY_DENIED);
    }

    private static TrinoException targetDenied()
    {
        return new TrinoException(PERMISSION_DENIED, TARGET_DENIED);
    }

    /**
     * A metadata request of a remote read session, the scan included. A failure keeps its error code and
     * loses its message and cause: the client's message can hold the request URI and
     * the response body.
     */
    private <T> T discover(Supplier<T> request)
    {
        if (!scope.redactsDiscovery()) {
            return request.get();
        }
        try {
            return request.get();
        }
        catch (TrinoException e) {
            if (PERMISSION_DENIED.toErrorCode().equals(e.getErrorCode())) {
                throw requestDenied();
            }
            ErrorCode code = e.getErrorCode();
            throw new TrinoException(() -> code, DISCOVERY_FAILED);
        }
    }

    private static TrinoException requestDenied()
    {
        return new TrinoException(PERMISSION_DENIED, REQUEST_DENIED);
    }

    private static TrinoException localTableDenied()
    {
        return new TrinoException(PERMISSION_DENIED, LOCAL_TABLE_DENIED);
    }

    private static TrinoException listingDenied()
    {
        return new TrinoException(NOT_SUPPORTED, "Dedicated Hoglake local read does not support catalog listing");
    }

    private static TrinoException writeDenied()
    {
        return new TrinoException(NOT_SUPPORTED, "Dedicated Hoglake local read is read-only");
    }

    private record Reader(
            String token,
            HoglakeReadSessionContext context,
            Optional<HoglakeClient> remoteClient,
            Optional<HoglakeClient> localClient,
            Map<SchemaTableName, HoglakeTableHandle> pinnedTables,
            Map<String, Boolean> schemaExistence,
            Scope scope)
    {
        HoglakeClient clientFor(ConnectorSession session, boolean remote)
        {
            return (remote ? remoteClient : localClient)
                    .orElseThrow(HoglakeDedicatedReadPath::requestDenied)
                    .forQuery(session.getQueryId());
        }

        void close()
        {
            remoteClient.ifPresent(HoglakeClient::close);
            localClient.ifPresent(HoglakeClient::close);
        }

        @Override
        public String toString()
        {
            return "Reader{redacted}";
        }
    }

    private final class DedicatedSplitManager
            implements ConnectorSplitManager
    {
        @Override
        public ConnectorSplitSource getSplits(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorTableHandle table,
                Set<ColumnHandle> dynamicFilterColumns,
                Constraint constraint)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(table, reader);
            if (handle.pushedAggregates().isPresent()) {
                return new FixedSplitSource(ImmutableList.of(HoglakeSplit.pushedAggregationSplit()));
            }
            if (handle.constraint().isNone() || constraint.getSummary().isNone()) {
                return new FixedSplitSource(ImmutableList.of());
            }

            Set<Long> statsFields = handle.remote()
                    ? HoglakeFilePruner.prunableFieldIds(handle.constraint()).stream()
                      .filter(id -> id > 0)
                      .collect(toImmutableSet())
                    : ImmutableSet.of();
            List<HoglakeDtos.ScanFile> scanFiles = discover(() -> {
                HoglakeClient client = reader.clientFor(session, handle.remote());
                if (handle.remote()) {
                    return client.planningScanPinned(
                            handle.schemaName(),
                            handle.tableName(),
                            handle.snapshotId(),
                            handle.tableUuid(),
                            statsFields);
                }
                return client.scanPinned(
                        handle.schemaName(),
                        handle.tableName(),
                        handle.snapshotId(),
                        handle.tableUuid());
            });

            HoglakeReadSessionContext context = reader.context();

            // Validate every returned file and deletion vector before pruning or emitting any split.
            for (HoglakeDtos.ScanFile file : scanFiles) {
                if (file == null || file.dataFile() == null) {
                    throw scope.tableDenied(handle.remote());
                }
                HoglakeDtos.DataFile dataFile = file.dataFile();
                scope.requireLocation(context, dataFile.path(), handle.remote());
                if (dataFile.fileSizeBytes() < 0) {
                    throw scope.tableDenied(handle.remote());
                }
                HoglakeDtos.DeleteFile deleteFile = file.deleteFile();
                if (deleteFile != null) {
                    scope.requireLocation(context, deleteFile.path(), handle.remote());
                    if (deleteFile.dataFileId() != dataFile.dataFileId() || deleteFile.fileSizeBytes() < 0) {
                        throw scope.tableDenied(handle.remote());
                    }
                }
            }

            if (handle.remote() && !statsFields.isEmpty()) {
                scanFiles = scanFiles.stream()
                        .filter(file -> HoglakeFilePruner.mayContain(handle.constraint(), file.dataFile()))
                        .toList();
            }

            long maxSplitSize = HoglakeSessionProperties.getMaxSplitSize(session).toBytes();
            return new FixedSplitSource(toLocalSplits(scanFiles, maxSplitSize));
        }

        @Override
        public ConnectorSplitSource getSplits(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorTableFunctionHandle function)
        {
            verifier.verify(session);
            throw writeDenied();
        }
    }

    private final class DedicatedMetadata
            implements ConnectorMetadata
    {
        private final ConnectorTransactionHandle transaction;
        private final boolean autoCommit;

        private DedicatedMetadata(ConnectorTransactionHandle transaction, boolean autoCommit)
        {
            this.transaction = requireNonNull(transaction, "transaction is null");
            this.autoCommit = autoCommit;
        }

        private void requireAutocommit()
        {
            if (!autoCommit) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake local writes require autocommit mode");
            }
        }

        private boolean canWriteLocal(HoglakeReadSessionContext context, String schemaName)
        {
            if (!scope.localWrite()) {
                return false;
            }
            try {
                scope.requireLocalWrite(context, schemaName, false);
                return true;
            }
            catch (TrinoException ignored) {
                return false;
            }
        }

        @Override
        public Optional<Type> getSupportedType(ConnectorSession session, Map<String, Object> properties, Type type)
        {
            if (type instanceof ArrayType array) {
                return Optional.of(new ArrayType(getSupportedType(session, properties, array.getElementType()).orElse(array.getElementType())));
            }
            if (type instanceof MapType map) {
                return Optional.of(new MapType(
                        getSupportedType(session, properties, map.getKeyType()).orElse(map.getKeyType()),
                        getSupportedType(session, properties, map.getValueType()).orElse(map.getValueType()),
                        new TypeOperators()));
            }
            if (type instanceof RowType row) {
                return Optional.of(RowType.from(row.getFields().stream()
                        .map(field -> new RowType.Field(field.getName(), getSupportedType(session, properties, field.getType()).orElse(field.getType())))
                        .toList()));
            }
            if (type instanceof VarcharType) {
                return Optional.of(VarcharType.VARCHAR);
            }
            if (type instanceof TimeType time && time.getPrecision() <= 6) {
                return Optional.of(TimeType.TIME_MICROS);
            }
            if (type instanceof TimestampType timestamp && timestamp.getPrecision() <= 9) {
                return Optional.of(timestamp.getPrecision() <= 6 ? TimestampType.TIMESTAMP_MICROS : TimestampType.TIMESTAMP_NANOS);
            }
            if (type instanceof TimestampWithTimeZoneType timestamp && timestamp.getPrecision() <= 6) {
                return Optional.of(TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS);
            }
            return Optional.empty();
        }

        @Override
        public boolean schemaExists(ConnectorSession session, String schemaName)
        {
            Reader reader = reader(session, transaction);
            Optional<Boolean> remote = scope.resolveRemote(schemaName, reader.context());
            if (remote.isEmpty()) {
                return false;
            }
            Boolean cached = reader.schemaExistence().get(schemaName);
            if (cached != null) {
                return cached;
            }
            boolean isRemote = remote.orElseThrow();
            boolean exists = discover(() -> reader.clientFor(session, isRemote).findNamespace(schemaName))
                    .filter(namespace -> Scope.answersRequestedSchema(schemaName, namespace.name()) && namespace.isRemote() == isRemote)
                    .isPresent();
            reader.schemaExistence().putIfAbsent(schemaName, exists);
            return exists;
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session)
        {
            Reader reader = reader(session, transaction);
            if (!scope.supportsRemote()) {
                throw scope.listingDenied();
            }
            Set<String> schemas = new LinkedHashSet<>();
            for (String teamSchema : scope.teamSchemas(reader.context())) {
                if (schemaExists(session, teamSchema)) {
                    schemas.add(teamSchema);
                }
            }
            if (scope.localWrite() && scope.supportsLocal()) {
                for (HoglakeDtos.Namespace namespace : discover(() -> reader.clientFor(session, false).listLocalNamespaces())) {
                    if (namespace != null
                            && !namespace.isRemote()
                            && scope.isAllowedLocalSchema(namespace.name(), reader.context())) {
                        schemas.add(namespace.name());
                    }
                }
            }
            return ImmutableList.copyOf(schemas);
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
        {
            Reader reader = reader(session, transaction);
            if (!scope.supportsRemote()) {
                throw scope.listingDenied();
            }
            Set<String> teamSchemas = scope.teamSchemas(reader.context());
            if (schemaName.isPresent()) {
                String requested = schemaName.get();
                if (teamSchemas.contains(requested)) {
                    if (!schemaExists(session, requested)) {
                        return ImmutableList.of();
                    }
                    return discover(() -> reader.clientFor(session, true).listTables(requested)).stream()
                            .filter(table -> table != null && table.name() != null && !table.name().isBlank())
                            .map(table -> new SchemaTableName(requested, table.name()))
                            .collect(toImmutableList());
                }
                if (!scope.localWrite()
                        || !scope.supportsLocal()
                        || !scope.isAllowedLocalSchema(requested, reader.context())
                        // The server lists a local team namespace spelled otherwise, which does not exist for this caller
                        || (Scope.isProtectedSchema(requested) && !schemaExists(session, requested))) {
                    return ImmutableList.of();
                }
                ImmutableList.Builder<SchemaTableName> localRelations = ImmutableList.builder();
                discover(() -> reader.clientFor(session, false).listLocalTables(requested)).stream()
                        .filter(table -> table != null && table.name() != null && !table.name().isBlank())
                        .map(table -> new SchemaTableName(requested, table.name()))
                        .forEach(localRelations::add);
                discover(() -> reader.clientFor(session, false).listLocalViews(requested)).stream()
                        .filter(view -> view != null && view.name() != null && !view.name().isBlank() && HoglakeViews.DIALECT.equalsIgnoreCase(view.dialect()))
                        .map(view -> new SchemaTableName(requested, view.name()))
                        .forEach(localRelations::add);
                return localRelations.build();
            }
            ImmutableList.Builder<SchemaTableName> tables = ImmutableList.builder();
            for (String teamSchema : teamSchemas) {
                if (schemaExists(session, teamSchema)) {
                    discover(() -> reader.clientFor(session, true).listTables(teamSchema)).stream()
                            .filter(table -> table != null && table.name() != null && !table.name().isBlank())
                            .map(table -> new SchemaTableName(teamSchema, table.name()))
                            .forEach(tables::add);
                }
            }
            if (scope.localWrite() && scope.supportsLocal()) {
                for (HoglakeDtos.Namespace namespace : discover(() -> reader.clientFor(session, false).listLocalNamespaces())) {
                    if (namespace == null
                            || namespace.isRemote()
                            || !scope.isAllowedLocalSchema(namespace.name(), reader.context())) {
                        continue;
                    }
                    String localSchema = namespace.name();
                    discover(() -> reader.clientFor(session, false).listLocalTables(localSchema)).stream()
                            .filter(table -> table != null && table.name() != null && !table.name().isBlank())
                            .map(table -> new SchemaTableName(localSchema, table.name()))
                            .forEach(tables::add);
                    discover(() -> reader.clientFor(session, false).listLocalViews(localSchema)).stream()
                            .filter(view -> view != null && view.name() != null && !view.name().isBlank() && HoglakeViews.DIALECT.equalsIgnoreCase(view.dialect()))
                            .map(view -> new SchemaTableName(localSchema, view.name()))
                            .forEach(tables::add);
                }
            }
            return tables.build();
        }

        @Override
        public ConnectorTableHandle getTableHandle(
                ConnectorSession session,
                SchemaTableName tableName,
                Optional<ConnectorTableVersion> startVersion,
                Optional<ConnectorTableVersion> endVersion)
        {
            Reader reader = reader(session, transaction);
            if (startVersion.isPresent() || endVersion.isPresent()) {
                throw new TrinoException(NOT_SUPPORTED, scope.supportsRemote()
                        ? "Table versioning is not supported by a Hoglake read session"
                        : "Table versioning is not supported by dedicated Hoglake local read");
            }
            Optional<Boolean> remote = scope.resolveRemote(tableName.getSchemaName(), reader.context());
            if (remote.isEmpty()) {
                return null;
            }
            boolean isRemote = remote.orElseThrow();
            HoglakeTableHandle cached = reader.pinnedTables().get(tableName);
            if (cached != null) {
                return cached;
            }
            // The engine resolves a table without asking for its schema first. In remote and
            // combined modes the server must answer the namespace itself with the expected
            // locality before any table of it is pinned.
            if ((isRemote || scope.mode() == Scope.Mode.COMBINED) && !schemaExists(session, tableName.getSchemaName())) {
                return null;
            }
            boolean requestTotals = HoglakeSessionProperties.isStatisticsEnabled(session);
            Optional<HoglakeDtos.Table> found = discover(() -> requestTotals
                    ? reader.clientFor(session, isRemote).getTableWithTotals(tableName.getSchemaName(), tableName.getTableName())
                    : reader.clientFor(session, isRemote).getTable(tableName.getSchemaName(), tableName.getTableName()));
            if (found.isEmpty()) {
                return null;
            }
            HoglakeDtos.Table table = found.get();
            if (table.isRemote() != isRemote) {
                throw scope.tableDenied(isRemote);
            }
            if (Scope.isProtectedSchema(tableName.getSchemaName())
                    && HoglakeMetadata.foldEquals(tableName.getSchemaName(), table.namespace())
                    && !Scope.answersRequestedSchema(tableName.getSchemaName(), table.namespace())) {
                // A local team namespace spelled otherwise does not exist for this caller; an
                // answer for any other namespace falls through to the refusal below
                return null;
            }
            // The handle is pinned and authorized under the requested names, so an answer for
            // another table is refused. Hoglake answers with the stored spelling, which may
            // differ from Trino's lowercased name in ASCII case only.
            if (!HoglakeMetadata.foldEquals(tableName.getSchemaName(), table.namespace())
                    || !HoglakeMetadata.foldEquals(tableName.getTableName(), table.name())
                    || !isCanonicalUuid(table.tableUuid())
                    || table.readSnapshotId() == null
                    || table.readSnapshotId() < 0
                    || table.columns() == null
                    || table.columns().isEmpty()) {
                throw scope.tableDenied(isRemote);
            }

            List<HoglakeColumnHandle> columns = table.columns().stream()
                    .map(HoglakeDedicatedReadPath::toColumnHandle)
                    .collect(toImmutableList());
            if (columns.stream().anyMatch(column -> column.name() == null || column.name().isBlank())
                    || columns.stream().map(HoglakeColumnHandle::name).distinct().count() != columns.size()) {
                throw scope.tableDenied(isRemote);
            }
            long readSnapshotId = table.readSnapshotId();
            HoglakeTableHandle handle = new HoglakeTableHandle(
                    tableName.getSchemaName(),
                    tableName.getTableName(),
                    readSnapshotId,
                    table.tableUuid(),
                    columns,
                    TupleDomain.all(),
                    ImmutableList.of(),
                    ImmutableList.of(),
                    false,
                    OptionalLong.empty(),
                    isRemote,
                    table.namespace(),
                    table.name())
                    .withTotals(
                            table.exactRecordCount(readSnapshotId),
                            table.exactDeleteCount(readSnapshotId));
            HoglakeTableHandle existing = reader.pinnedTables().putIfAbsent(tableName, handle);
            return existing != null ? existing : handle;
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(table, reader);
            return new ConnectorTableMetadata(
                    handle.schemaTableName(),
                    handle.columns().stream()
                            .map(HoglakeColumnHandle::columnMetadata)
                            .collect(toImmutableList()));
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            ImmutableMap.Builder<String, ColumnHandle> columns = ImmutableMap.builder();
            for (HoglakeColumnHandle column : handle.columns()) {
                columns.put(column.name(), column);
            }
            return columns.buildOrThrow();
        }

        @Override
        public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(tableHandle, reader);
            return ((HoglakeColumnHandle) columnHandle).columnMetadata();
        }

        @Override
        public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            return HoglakeStatistics.build(session, handle, true);
        }

        @Override
        public ConnectorTableProperties getTableProperties(ConnectorSession session, ConnectorTableHandle table)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(table, reader);
            return ConnectorMetadata.super.getTableProperties(session, table);
        }

        @Override
        public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle table, Constraint constraint)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(table, reader);
            TupleDomain<HoglakeColumnHandle> predicate = handle.constraint()
                    .intersect(constraint.getSummary().transformKeys(HoglakeColumnHandle.class::cast));
            if (predicate.equals(handle.constraint())) {
                return Optional.empty();
            }
            return Optional.of(new ConstraintApplicationResult<>(
                    handle.withConstraint(predicate),
                    constraint.getSummary(),
                    constraint.getExpression(),
                    false));
        }

        @Override
        public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
                ConnectorSession session,
                ConnectorTableHandle table,
                List<ConnectorExpression> projections,
                Map<String, ColumnHandle> assignments)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(table, reader);
            if (projections.isEmpty()) {
                // Keep count queries on the Parquet read path instead of metadata counts.
                return Optional.empty();
            }
            return HoglakeVariantProjections.applyProjection(handle, projections, assignments);
        }

        @Override
        public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(ConnectorSession session, ConnectorTableHandle handle, long limit)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(handle, reader);
            return Optional.empty();
        }

        @Override
        public Optional<SampleApplicationResult<ConnectorTableHandle>> applySample(ConnectorSession session, ConnectorTableHandle handle, SampleType sampleType, double sampleRatio)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(handle, reader);
            return Optional.empty();
        }

        @Override
        public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
                ConnectorSession session,
                ConnectorTableHandle tableHandle,
                List<AggregateFunction> aggregates,
                Map<String, ColumnHandle> assignments,
                List<List<ColumnHandle>> groupingSets)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(tableHandle, reader);
            // Keep dedicated read-session query answers on the Parquet read path until
            // file registrations carry catalog-verified row counts.
            return Optional.empty();
        }

        @Override
        public Optional<JoinApplicationResult<ConnectorTableHandle>> applyJoin(
                ConnectorSession session,
                JoinType joinType,
                ConnectorTableHandle left,
                ConnectorTableHandle right,
                ConnectorExpression joinCondition,
                Map<String, ColumnHandle> leftAssignments,
                Map<String, ColumnHandle> rightAssignments,
                JoinStatistics statistics)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(left, reader);
            validateLocalTableHandle(right, reader);
            return Optional.empty();
        }

        @Override
        public Optional<TopNApplicationResult<ConnectorTableHandle>> applyTopN(
                ConnectorSession session,
                ConnectorTableHandle handle,
                long topNCount,
                List<SortItem> sortItems,
                Map<String, ColumnHandle> assignments)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(handle, reader);
            return Optional.empty();
        }

        @Override
        public Optional<TableFunctionApplicationResult<ConnectorTableHandle>> applyTableFunction(ConnectorSession session, ConnectorTableFunctionHandle handle)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public void validateScan(ConnectorSession session, ConnectorTableHandle handle)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(handle, reader);
        }

        @Override
        public Optional<TableScanRedirectApplicationResult> applyTableScanRedirect(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(tableHandle, reader);
            return Optional.empty();
        }

        @Override
        public boolean allowSplittingReadIntoMultipleSubQueries(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(tableHandle, reader);
            return false;
        }

        @Override
        public Optional<ConnectorTableCredentials> getTableCredentials(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            validateLocalTableHandle(tableHandle, reader);
            return Optional.empty();
        }

        @Override
        public Iterator<RelationColumnsMetadata> streamRelationColumns(
                ConnectorSession session,
                Optional<String> schemaName,
                UnaryOperator<Set<SchemaTableName>> relationFilter)
        {
            Reader reader = reader(session, transaction);
            if (!scope.supportsRemote()) {
                throw scope.listingDenied();
            }
            // The columns of the session's own team schema, each from the table's pinned handle
            Set<SchemaTableName> tables = relationFilter.apply(ImmutableSet.copyOf(listTables(session, schemaName)));
            ImmutableList.Builder<RelationColumnsMetadata> relations = ImmutableList.builder();
            for (SchemaTableName name : tables) {
                boolean allowed = scope.teamSchemas(reader.context()).contains(name.getSchemaName())
                        || (scope.localWrite() && scope.supportsLocal()
                        && scope.isAllowedLocalSchema(name.getSchemaName(), reader.context()));
                if (!allowed) {
                    continue;
                }
                ConnectorTableHandle handle = getTableHandle(session, name, Optional.empty(), Optional.empty());
                if (handle != null) {
                    relations.add(RelationColumnsMetadata.forTable(name, getTableMetadata(session, handle).getColumns()));
                }
            }
            return relations.build().iterator();
        }

        @Override
        public Iterator<RelationCommentMetadata> streamRelationComments(
                ConnectorSession session,
                Optional<String> schemaName,
                UnaryOperator<Set<SchemaTableName>> relationFilter)
        {
            reader(session, transaction);
            if (scope.supportsRemote()) {
                // No comment is read on this path
                return ImmutableList.<RelationCommentMetadata>of().iterator();
            }
            throw scope.listingDenied();
        }

        @SuppressWarnings("deprecation")
        @Override
        public Map<SchemaTableName, List<ColumnMetadata>> listTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
        {
            reader(session, transaction);
            throw scope.listingDenied();
        }

        @SuppressWarnings("deprecation")
        @Override
        public Iterator<TableColumnsMetadata> streamTableColumns(ConnectorSession session, SchemaTablePrefix prefix)
        {
            reader(session, transaction);
            throw scope.listingDenied();
        }

        @Override
        public Optional<ConnectorTableExecuteHandle> getTableHandleForExecute(
                ConnectorSession session,
                ConnectorAccessControl accessControl,
                ConnectorTableHandle tableHandle,
                String procedureName,
                Map<String, Object> executeProperties,
                RetryMode retryMode)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public Optional<ConnectorTableExecuteHandle> getTableHandleForMaterializedViewExecute(
                ConnectorSession session,
                ConnectorAccessControl accessControl,
                ConnectorTableHandle tableHandle,
                String procedureName,
                Map<String, Object> executeProperties,
                RetryMode retryMode)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public Set<ColumnHandle> getColumnHandlesForTableExecute(
                ConnectorSession session,
                ConnectorTableHandle tableHandle,
                ConnectorTableExecuteHandle connectorTableExecuteHandle)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public Optional<ConnectorTableLayout> getLayoutForTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public BeginTableExecuteResult<ConnectorTableExecuteHandle, ConnectorTableHandle> beginTableExecute(
                ConnectorSession session,
                ConnectorTableExecuteHandle tableExecuteHandle,
                ConnectorTableHandle updatedSourceTableHandle)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public Map<String, Long> finishTableExecute(
                ConnectorSession session,
                ConnectorTableExecuteHandle tableExecuteHandle,
                Collection<Slice> fragments,
                List<Object> tableExecuteState)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public Map<String, Long> executeTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public Optional<ConnectorTableLayout> getNewTableLayout(ConnectorSession session, ConnectorTableMetadata tableMetadata)
        {
            Reader reader = reader(session, transaction);
            scope.requireLocalWrite(reader.context(), tableMetadata.getTable().getSchemaName(), false);
            return Optional.empty();
        }

        @Override
        public Optional<ConnectorTableLayout> getInsertLayout(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            return Optional.empty();
        }

        @Override
        public void createSchema(ConnectorSession session, String schemaName, Map<String, Object> properties, TrinoPrincipal owner)
        {
            Reader reader = reader(session, transaction);
            scope.requireLocalWrite(reader.context(), schemaName, true);
            requireAutocommit();
            if (!properties.isEmpty() || (owner != null && (owner.getType() != PrincipalType.USER || !owner.getPrincipalName().equals(session.getUser())))) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake local schema properties and custom owners are not supported");
            }
            discover(() -> {
                reader.clientFor(session, false).createLocalNamespace(schemaName);
                return null;
            });
            reader.schemaExistence().remove(schemaName);
        }

        @Override
        public void dropSchema(ConnectorSession session, String schemaName, boolean cascade)
        {
            Reader reader = reader(session, transaction);
            scope.requireLocalWrite(reader.context(), schemaName, true);
            requireAutocommit();
            if (cascade) {
                throw new TrinoException(NOT_SUPPORTED, "DROP SCHEMA CASCADE is not supported by Hoglake local writes");
            }
            HoglakeClient localClient = reader.clientFor(session, false);
            HoglakeDtos.Namespace namespace = discover(() -> localClient.findNamespace(schemaName))
                    .filter(ns -> !ns.isRemote() && Scope.answersRequestedSchema(schemaName, ns.name()) && ns.namespaceId() != null)
                    .orElseThrow(() -> new SchemaNotFoundException(schemaName));
            discover(() -> {
                localClient.dropLocalNamespace(schemaName, namespace.namespaceId());
                return null;
            });
            reader.schemaExistence().remove(schemaName);
        }

        @Override
        public void createTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, SaveMode saveMode)
        {
            Reader reader = reader(session, transaction);
            SchemaTableName tableName = tableMetadata.getTable();
            scope.requireLocalWrite(reader.context(), tableName.getSchemaName(), false);
            requireAutocommit();
            if (!tableMetadata.getProperties().isEmpty()) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake local table properties are not supported");
            }
            if (tableMetadata.getComment().isPresent()) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake local table comments are not supported");
            }
            List<HoglakeDtos.ColumnDefinition> columns = toLocalColumnDefinitions(tableMetadata.getColumns());
            if (Scope.isProtectedSchema(tableName.getSchemaName()) && !schemaExists(session, tableName.getSchemaName())) {
                // The server would create the table in a local team namespace spelled otherwise
                throw new SchemaNotFoundException(tableName.getSchemaName());
            }
            String expectedTableUuid = saveMode == SaveMode.REPLACE
                    ? discover(() -> reader.clientFor(session, false).getTable(tableName.getSchemaName(), tableName.getTableName()))
                      .map(HoglakeDtos.Table::tableUuid)
                      .orElse(null)
                    : null;
            // Use create-only semantics when an absent target is replaced so a concurrent create
            // cannot be silently dropped and replaced unconditionally.
            boolean effectiveReplace = expectedTableUuid != null;
            try {
                discover(() -> reader.clientFor(session, false).createLocalTable(
                        tableName.getSchemaName(),
                        tableName.getTableName(),
                        columns,
                        effectiveReplace,
                        expectedTableUuid,
                        List.of()));
            }
            catch (TrinoException e) {
                if (ALREADY_EXISTS.toErrorCode().equals(e.getErrorCode()) || TABLE_ALREADY_EXISTS.toErrorCode().equals(e.getErrorCode())) {
                    if (saveMode == SaveMode.IGNORE) {
                        return;
                    }
                    throw new TrinoException(TABLE_ALREADY_EXISTS, "Table already exists: " + tableName);
                }
                throw e;
            }
            reader.pinnedTables().remove(tableName);
        }

        @Override
        public void dropTable(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            requireAutocommit();
            discover(() -> {
                reader.clientFor(session, false).dropLocalTable(handle.schemaName(), handle.tableName(), handle.tableUuid());
                return null;
            });
            reader.pinnedTables().remove(handle.schemaTableName());
        }

        @Override
        public void renameTable(ConnectorSession session, ConnectorTableHandle tableHandle, SchemaTableName newTableName)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            scope.requireLocalWrite(reader.context(), newTableName.getSchemaName(), false);
            requireAutocommit();
            if (!handle.schemaName().equals(newTableName.getSchemaName())) {
                throw new TrinoException(NOT_SUPPORTED, "Moving Hoglake tables between schemas is not supported");
            }
            discover(() -> reader.clientFor(session, false).alterLocalTable(
                    handle.storedNamespace(),
                    handle.storedTableName(),
                    Map.of(
                            "table_uuid", handle.tableUuid(),
                            "base_snapshot_id", handle.snapshotId(),
                            "op", "rename_table",
                            "new_name", newTableName.getTableName())));
            reader.pinnedTables().remove(handle.schemaTableName());
            reader.pinnedTables().remove(newTableName);
        }

        @Override
        public void truncateTable(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            requireAutocommit();
            discover(() -> reader.clientFor(session, false).truncateLocalTable(
                    handle.storedNamespace(),
                    handle.storedTableName(),
                    handle.tableUuid()));
            reader.pinnedTables().remove(handle.schemaTableName());
        }

        @Override
        public void addColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnMetadata column, ColumnPosition position)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            requireAutocommit();
            if (!(position instanceof ColumnPosition.Last) || !column.isNullable()) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake ADD COLUMN supports nullable columns at the end");
            }
            HoglakeDtos.ColumnDefinition definition = toLocalColumnDefinitions(List.of(column)).getFirst();
            discover(() -> reader.clientFor(session, false).alterLocalTable(
                    handle.storedNamespace(),
                    handle.storedTableName(),
                    Map.of(
                            "table_uuid", handle.tableUuid(),
                            "base_snapshot_id", handle.snapshotId(),
                            "op", "add_column",
                            "column", definition)));
            reader.pinnedTables().remove(handle.schemaTableName());
        }

        @Override
        public void renameColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle source, String target)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            requireAutocommit();
            if (target == null || target.isBlank() || target.toLowerCase(ENGLISH).startsWith("_hog")) {
                throw new TrinoException(INVALID_COLUMN_REFERENCE, "Invalid column name: " + target);
            }
            discover(() -> reader.clientFor(session, false).alterLocalTable(
                    handle.storedNamespace(),
                    handle.storedTableName(),
                    Map.of(
                            "table_uuid", handle.tableUuid(),
                            "base_snapshot_id", handle.snapshotId(),
                            "op", "rename_column",
                            "from", ((HoglakeColumnHandle) source).name(),
                            "to", target)));
            reader.pinnedTables().remove(handle.schemaTableName());
        }

        @Override
        public void dropColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            requireAutocommit();
            discover(() -> reader.clientFor(session, false).alterLocalTable(
                    handle.storedNamespace(),
                    handle.storedTableName(),
                    Map.of(
                            "table_uuid", handle.tableUuid(),
                            "base_snapshot_id", handle.snapshotId(),
                            "op", "drop_column",
                            "name", ((HoglakeColumnHandle) column).name())));
            reader.pinnedTables().remove(handle.schemaTableName());
        }

        @Override
        public void setColumnType(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle column, Type type)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            requireAutocommit();
            HoglakeColumnHandle source = (HoglakeColumnHandle) column;
            if (!source.hoglakeType().equals(HoglakeTypes.toHoglakeType(source.type())) || !HoglakeTypes.canPromote(source.type(), type)) {
                throw new TrinoException(NOT_SUPPORTED, "Unsupported Hoglake column type change: %s to %s".formatted(source.type(), type));
            }
            discover(() -> reader.clientFor(session, false).alterLocalTable(
                    handle.storedNamespace(),
                    handle.storedTableName(),
                    Map.of(
                            "table_uuid", handle.tableUuid(),
                            "base_snapshot_id", handle.snapshotId(),
                            "op", "set_column_type",
                            "name", source.name(),
                            "type", HoglakeTypes.toHoglakeType(type))));
            reader.pinnedTables().remove(handle.schemaTableName());
        }

        @Override
        public void createView(
                ConnectorSession session,
                SchemaTableName viewName,
                ConnectorViewDefinition definition,
                Map<String, Object> viewProperties,
                SaveMode saveMode)
        {
            Reader reader = reader(session, transaction);
            scope.requireLocalWrite(reader.context(), viewName.getSchemaName(), false);
            requireAutocommit();
            HoglakeViews.validateCreate(definition, viewProperties);
            if (Scope.isProtectedSchema(viewName.getSchemaName()) && !schemaExists(session, viewName.getSchemaName())) {
                throw new SchemaNotFoundException(viewName.getSchemaName());
            }
            String encoded = HoglakeViews.encode(definition);
            try {
                discover(() -> reader.clientFor(session, false).createLocalView(
                        viewName.getSchemaName(),
                        viewName.getTableName(),
                        HoglakeViews.DIALECT,
                        encoded,
                        saveMode == SaveMode.REPLACE,
                        null,
                        saveMode == SaveMode.REPLACE ? HoglakeViews.DIALECT : null));
            }
            catch (TrinoException e) {
                if (saveMode == SaveMode.IGNORE
                        && (ALREADY_EXISTS.toErrorCode().equals(e.getErrorCode())
                        || TABLE_ALREADY_EXISTS.toErrorCode().equals(e.getErrorCode()))) {
                    return;
                }
                throw e;
            }
        }

        @Override
        public void dropView(ConnectorSession session, SchemaTableName viewName)
        {
            Reader reader = reader(session, transaction);
            scope.requireLocalWrite(reader.context(), viewName.getSchemaName(), false);
            requireAutocommit();
            try {
                discover(() -> {
                    reader.clientFor(session, false).dropLocalView(viewName.getSchemaName(), viewName.getTableName(), null);
                    return null;
                });
            }
            catch (TrinoException e) {
                if (e instanceof TableNotFoundException
                        || e instanceof ViewNotFoundException
                        || NOT_FOUND.toErrorCode().equals(e.getErrorCode())) {
                    throw new ViewNotFoundException(viewName);
                }
                throw e;
            }
        }

        @Override
        public void renameView(ConnectorSession session, SchemaTableName source, SchemaTableName target)
        {
            Reader reader = reader(session, transaction);
            scope.requireLocalWrite(reader.context(), source.getSchemaName(), false);
            scope.requireLocalWrite(reader.context(), target.getSchemaName(), false);
            requireAutocommit();
            if (!source.getSchemaName().equals(target.getSchemaName())) {
                throw new TrinoException(NOT_SUPPORTED, "Moving Hoglake views between schemas is not supported");
            }
            try {
                discover(() -> reader.clientFor(session, false).renameLocalView(
                        source.getSchemaName(),
                        source.getTableName(),
                        target.getTableName()));
            }
            catch (TrinoException e) {
                if (e instanceof TableNotFoundException
                        || e instanceof ViewNotFoundException
                        || NOT_FOUND.toErrorCode().equals(e.getErrorCode())) {
                    throw new ViewNotFoundException(source);
                }
                throw e;
            }
        }

        @Override
        public void setViewComment(ConnectorSession session, SchemaTableName viewName, Optional<String> comment)
        {
            Reader reader = reader(session, transaction);
            scope.requireLocalWrite(reader.context(), viewName.getSchemaName(), false);
            requireAutocommit();
            HoglakeDtos.View raw = discover(() -> reader.clientFor(session, false).getLocalView(viewName.getSchemaName(), viewName.getTableName()))
                    .orElseThrow(() -> new ViewNotFoundException(viewName));
            ConnectorViewDefinition existing = HoglakeViews.decode(raw)
                    .orElseThrow(() -> new ViewNotFoundException(viewName));
            String encoded = HoglakeViews.encode(HoglakeViews.withComment(existing, comment));
            discover(() -> reader.clientFor(session, false).createLocalView(
                    viewName.getSchemaName(),
                    viewName.getTableName(),
                    HoglakeViews.DIALECT,
                    encoded,
                    true,
                    raw.viewUuid(),
                    HoglakeViews.DIALECT));
        }

        @Override
        public List<SchemaTableName> listViews(ConnectorSession session, Optional<String> schemaName)
        {
            Reader reader = reader(session, transaction);
            if (!scope.supportsRemote()) {
                throw scope.listingDenied();
            }
            if (!scope.localWrite() || !scope.supportsLocal()) {
                return ImmutableList.of();
            }
            if (schemaName.isPresent()) {
                String requested = schemaName.get();
                if (!scope.isAllowedLocalSchema(requested, reader.context())
                        || (Scope.isProtectedSchema(requested) && !schemaExists(session, requested))) {
                    return ImmutableList.of();
                }
                return discover(() -> reader.clientFor(session, false).listLocalViews(requested)).stream()
                        .filter(view -> view != null && view.name() != null && !view.name().isBlank() && HoglakeViews.DIALECT.equalsIgnoreCase(view.dialect()))
                        .map(view -> new SchemaTableName(requested, view.name()))
                        .collect(toImmutableList());
            }
            ImmutableList.Builder<SchemaTableName> views = ImmutableList.builder();
            for (HoglakeDtos.Namespace namespace : discover(() -> reader.clientFor(session, false).listLocalNamespaces())) {
                if (namespace == null
                        || namespace.isRemote()
                        || !scope.isAllowedLocalSchema(namespace.name(), reader.context())) {
                    continue;
                }
                String localSchema = namespace.name();
                discover(() -> reader.clientFor(session, false).listLocalViews(localSchema)).stream()
                        .filter(view -> view != null && view.name() != null && !view.name().isBlank() && HoglakeViews.DIALECT.equalsIgnoreCase(view.dialect()))
                        .map(view -> new SchemaTableName(localSchema, view.name()))
                        .forEach(views::add);
            }
            return views.build();
        }

        @Override
        public Optional<ConnectorViewDefinition> getView(ConnectorSession session, SchemaTableName viewName)
        {
            Reader reader = reader(session, transaction);
            if (scope.mode() == Scope.Mode.LOCAL_ONLY) {
                return Optional.empty();
            }
            Optional<Boolean> remote = scope.resolveRemote(viewName.getSchemaName(), reader.context());
            if (remote.isEmpty() || remote.orElseThrow()) {
                return Optional.empty();
            }
            if (!schemaExists(session, viewName.getSchemaName())) {
                return Optional.empty();
            }
            if (reader.pinnedTables().containsKey(viewName)) {
                return Optional.empty();
            }
            if (getTableHandle(session, viewName, Optional.empty(), Optional.empty()) != null) {
                return Optional.empty();
            }
            return discover(() -> reader.clientFor(session, false).getLocalView(viewName.getSchemaName(), viewName.getTableName()))
                    .flatMap(HoglakeViews::decode);
        }

        @Override
        public Map<SchemaTableName, ConnectorViewDefinition> getViews(ConnectorSession session, Optional<String> schemaName)
        {
            Reader reader = reader(session, transaction);
            if (!scope.supportsRemote()) {
                throw scope.listingDenied();
            }
            if (!scope.localWrite() || !scope.supportsLocal()) {
                return ImmutableMap.of();
            }
            Map<SchemaTableName, ConnectorViewDefinition> result = new LinkedHashMap<>();
            if (schemaName.isPresent()) {
                String requested = schemaName.get();
                if (!scope.isAllowedLocalSchema(requested, reader.context())
                        || (Scope.isProtectedSchema(requested) && !schemaExists(session, requested))) {
                    return ImmutableMap.of();
                }
                for (HoglakeDtos.View view : discover(() -> reader.clientFor(session, false).listLocalViews(requested))) {
                    if (view != null && view.name() != null && !view.name().isBlank()) {
                        HoglakeViews.decode(view).ifPresent(definition ->
                                result.put(new SchemaTableName(requested, view.name()), definition));
                    }
                }
                return result;
            }
            for (HoglakeDtos.Namespace namespace : discover(() -> reader.clientFor(session, false).listLocalNamespaces())) {
                if (namespace == null
                        || namespace.isRemote()
                        || !scope.isAllowedLocalSchema(namespace.name(), reader.context())) {
                    continue;
                }
                String localSchema = namespace.name();
                for (HoglakeDtos.View view : discover(() -> reader.clientFor(session, false).listLocalViews(localSchema))) {
                    if (view != null && view.name() != null && !view.name().isBlank()) {
                        HoglakeViews.decode(view).ifPresent(definition ->
                                result.put(new SchemaTableName(localSchema, view.name()), definition));
                    }
                }
            }
            return result;
        }

        @Override
        public TableStatisticsMetadata getStatisticsCollectionMetadataForWrite(ConnectorSession session, ConnectorTableMetadata tableMetadata, boolean tableReplace)
        {
            Reader reader = reader(session, transaction);
            scope.requireLocalWrite(reader.context(), tableMetadata.getTable().getSchemaName(), false);
            return TableStatisticsMetadata.empty();
        }

        @Override
        public ConnectorAnalyzeMetadata getStatisticsCollectionMetadata(ConnectorSession session, ConnectorTableHandle tableHandle, Map<String, Object> analyzeProperties)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public ConnectorTableHandle beginStatisticsCollection(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public void finishStatisticsCollection(ConnectorSession session, ConnectorTableHandle tableHandle, Collection<ComputedStatistics> computedStatistics)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public ConnectorOutputTableHandle beginCreateTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, Optional<ConnectorTableLayout> layout, RetryMode retryMode, boolean replace)
        {
            Reader reader = reader(session, transaction);
            SchemaTableName tableName = tableMetadata.getTable();
            StorageGrant grant = scope.requireLocalWrite(reader.context(), tableName.getSchemaName(), false);
            requireAutocommit();
            if (layout.isPresent()) {
                throw new TrinoException(NOT_SUPPORTED, "Custom layouts are not supported by Hoglake local writes");
            }
            if (retryMode != RetryMode.NO_RETRIES) {
                throw new TrinoException(NOT_SUPPORTED, "Task retries are not supported by Hoglake local writes");
            }
            if (!tableMetadata.getProperties().isEmpty()) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake local table properties are not supported");
            }
            if (tableMetadata.getComment().isPresent()) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake local table comments are not supported");
            }
            if (Scope.isProtectedSchema(tableName.getSchemaName()) && !schemaExists(session, tableName.getSchemaName())) {
                throw new SchemaNotFoundException(tableName.getSchemaName());
            }
            List<HoglakeDtos.ColumnDefinition> definitions = toLocalColumnDefinitions(tableMetadata.getColumns());
            List<HoglakeColumnHandle> writeColumns = HoglakePartitioning.initialColumns(definitions);
            HoglakeVariantShredding.checkWritable(writeColumns);
            Optional<HoglakeDtos.Table> existing = discover(() -> reader.clientFor(session, false)
                    .getTable(tableName.getSchemaName(), tableName.getTableName()));
            if (!replace && existing.isPresent()) {
                throw new TrinoException(TABLE_ALREADY_EXISTS, "Table already exists: " + tableName);
            }
            String dataPath = tableWritePath(grant, tableName.getSchemaName(), tableName.getTableName());
            reader.context().requirePrimaryWriteLocation(dataPath + "/probe.parquet", reader.context().storage().region());
            Optional<String> expectedTableUuid = replace ? existing.map(HoglakeDtos.Table::tableUuid) : Optional.empty();
            // When replacing an absent table, keep create-only semantics so a competing create
            // between begin and finish conflicts instead of being silently dropped.
            boolean effectiveReplace = expectedTableUuid.isPresent();
            return new HoglakeWriteHandle(
                    tableName.getSchemaName(),
                    tableName.getTableName(),
                    UUID.randomUUID().toString(),
                    0L,
                    dataPath,
                    writeColumns,
                    writeColumns,
                    Optional.empty(),
                    Optional.empty(),
                    List.of(),
                    List.of(),
                    false,
                    tableName.getSchemaName(),
                    tableName.getTableName(),
                    effectiveReplace,
                    expectedTableUuid);
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishCreateTable(
                ConnectorSession session,
                ConnectorOutputTableHandle tableHandle,
                Collection<Slice> fragments,
                Collection<ComputedStatistics> computedStatistics)
        {
            Reader reader = reader(session, transaction);
            HoglakeWriteHandle handle = (HoglakeWriteHandle) tableHandle;
            scope.requireLocalWrite(reader.context(), handle.namespace(), false);
            List<HoglakeDtos.LocalAddFile> addFiles = decodeFragments(fragments).stream()
                    .sorted(comparing(HoglakeDtos.FileRegistration::path)
                            .thenComparingLong(HoglakeDtos.FileRegistration::recordCount)
                            .thenComparingLong(HoglakeDtos.FileRegistration::fileSizeBytes)
                            .thenComparingLong(HoglakeDtos.FileRegistration::footerSize))
                    .map(file -> toLocalAddFile(reader.context(), file))
                    .toList();
            List<HoglakeDtos.ColumnDefinition> columns = handle.columns().stream()
                    .map(column -> HoglakeTypes.columnDefinition(column.name(), column.type(), column.nullable()))
                    .toList();
            try {
                discover(() -> reader.clientFor(session, false).createLocalTable(
                        handle.storedNamespace(),
                        handle.storedTableName(),
                        columns,
                        handle.replace(),
                        handle.expectedTableUuid().orElse(null),
                        addFiles));
            }
            catch (TrinoException e) {
                if (ALREADY_EXISTS.toErrorCode().equals(e.getErrorCode())) {
                    throw new TrinoException(TABLE_ALREADY_EXISTS, "Table already exists: " + handle.namespace() + "." + handle.table());
                }
                throw e;
            }
            reader.pinnedTables().remove(new SchemaTableName(handle.namespace(), handle.table()));
            return Optional.empty();
        }

        @Override
        public ConnectorInsertTableHandle beginInsert(ConnectorSession session, ConnectorTableHandle tableHandle, List<ColumnHandle> columns, RetryMode retryMode)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            StorageGrant grant = scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            requireAutocommit();
            if (retryMode != RetryMode.NO_RETRIES) {
                throw new TrinoException(NOT_SUPPORTED, "Task retries are not supported by Hoglake local writes");
            }
            requireUnpartitionedLocalTable(reader, session, handle);
            handle.columns().forEach(column -> HoglakeTypes.toHoglakeType(column.type()));
            HoglakeVariantShredding.checkWritable(handle.columns());
            List<HoglakeColumnHandle> inputs = columns.stream().map(HoglakeColumnHandle.class::cast).toList();
            for (HoglakeColumnHandle column : handle.columns()) {
                if (!column.nullable() && !inputs.contains(column)) {
                    throw new TrinoException(CONSTRAINT_VIOLATION, "Missing required column: " + column.name());
                }
            }
            String dataPath = tableWritePath(grant, handle.storedNamespace(), handle.storedTableName());
            reader.context().requirePrimaryWriteLocation(dataPath + "/probe.parquet", reader.context().storage().region());
            return new HoglakeWriteHandle(
                    handle.schemaName(),
                    handle.tableName(),
                    handle.tableUuid(),
                    handle.snapshotId(),
                    dataPath,
                    handle.columns(),
                    inputs,
                    Optional.empty(),
                    Optional.empty(),
                    List.of(),
                    List.of(),
                    false,
                    handle.storedNamespace(),
                    handle.storedTableName());
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishInsert(
                ConnectorSession session,
                ConnectorInsertTableHandle insertHandle,
                List<ConnectorTableHandle> sourceTableHandles,
                Collection<Slice> fragments,
                Collection<ComputedStatistics> computedStatistics)
        {
            Reader reader = reader(session, transaction);
            HoglakeWriteHandle handle = (HoglakeWriteHandle) insertHandle;
            scope.requireLocalWrite(reader.context(), handle.namespace(), false);
            commitLocalAppend(session, reader, handle, fragments);
            return Optional.empty();
        }

        @Override
        public ConnectorInsertTableHandle beginRefreshMaterializedView(
                ConnectorSession session,
                ConnectorTableHandle tableHandle,
                List<ConnectorTableHandle> sourceTableHandles,
                boolean hasForeignSourceTables,
                RetryMode retryMode,
                RefreshType refreshType)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishRefreshMaterializedView(
                ConnectorSession session,
                ConnectorTableHandle tableHandle,
                ConnectorInsertTableHandle insertHandle,
                Collection<Slice> fragments,
                Collection<ComputedStatistics> computedStatistics,
                List<ConnectorTableHandle> sourceTableHandles,
                boolean hasForeignSourceTables,
                boolean hasSourceTableFunctions,
                boolean hasNonDeterministicFunctions)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public RowChangeParadigm getRowChangeParadigm(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            return RowChangeParadigm.DELETE_ROW_AND_INSERT_ROW;
        }

        @Override
        public ColumnHandle getMergeRowIdColumnHandle(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            return HoglakeColumnHandle.ROW_ID;
        }

        @Override
        public Optional<ConnectorPartitioningHandle> getUpdateLayout(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return Optional.empty();
        }

        @Override
        public ConnectorMergeTableHandle beginMerge(
                ConnectorSession session,
                ConnectorTableHandle tableHandle,
                Map<Integer, Collection<ColumnHandle>> updateCaseColumns,
                RetryMode retryMode)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle handle = validateLocalTableHandle(tableHandle, reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            StorageGrant grant = scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            requireAutocommit();
            if (retryMode != RetryMode.NO_RETRIES) {
                throw new TrinoException(NOT_SUPPORTED, "Task retries are not supported by Hoglake local writes");
            }
            requireUnpartitionedLocalTable(reader, session, handle);
            if (!updateCaseColumns.isEmpty()) {
                HoglakeVariantShredding.checkWritable(handle.columns());
            }
            handle.columns().forEach(column -> HoglakeTypes.toHoglakeType(column.type()));
            String dataPath = tableWritePath(grant, handle.storedNamespace(), handle.storedTableName());
            reader.context().requirePrimaryWriteLocation(dataPath + "/probe.parquet", reader.context().storage().region());
            return new HoglakeDeleteHandle(
                    handle,
                    dataPath,
                    UUID.randomUUID().toString(),
                    Optional.empty(),
                    List.of(),
                    List.of(),
                    false);
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishMerge(
                ConnectorSession session,
                ConnectorMergeTableHandle mergeTableHandle,
                List<ConnectorTableHandle> sourceTableHandles,
                Collection<Slice> fragments,
                Collection<ComputedStatistics> computedStatistics)
        {
            return finishMerge(session, mergeTableHandle, sourceTableHandles, fragments, computedStatistics, MemoryContext.NO_LIMIT);
        }

        @Override
        public Optional<ConnectorOutputMetadata> finishMerge(
                ConnectorSession session,
                ConnectorMergeTableHandle mergeTableHandle,
                List<ConnectorTableHandle> sourceTableHandles,
                Collection<Slice> fragments,
                Collection<ComputedStatistics> computedStatistics,
                MemoryContext memoryContext)
        {
            Reader reader = reader(session, transaction);
            HoglakeDeleteHandle delete = (HoglakeDeleteHandle) mergeTableHandle;
            HoglakeTableHandle handle = validateLocalTableHandle(delete.table(), reader);
            if (handle.remote()) {
                throw new TrinoException(PERMISSION_DENIED, "Hoglake remote table is read-only");
            }
            scope.requireLocalWrite(reader.context(), handle.schemaName(), false);
            HoglakeClient localClient = reader.clientFor(session, false);
            HoglakeDeletePublisher publisher = new HoglakeDeletePublisher(
                    localClient,
                    sessionFileSystems.create(session),
                    scanFile -> validateLocalScanFile(reader.context(), scanFile));
            discover(() -> {
                publisher.publish(delete, fragments, memoryContext, commit -> {
                    List<HoglakeDtos.LocalAddFile> addFiles = commit.appends().stream()
                            .flatMap(append -> append.files().stream())
                            .map(file -> toLocalAddFile(reader.context(), file))
                            .toList();
                    List<HoglakeDtos.LocalAddDv> addDvs = commit.deletes().stream()
                            .flatMap(deletes -> deletes.files().stream())
                            .map(dv -> toLocalAddDv(reader.context(), dv))
                            .toList();
                    if (!addFiles.isEmpty() || !addDvs.isEmpty()) {
                        localClient.commitLocalTable(
                                handle.storedNamespace(),
                                handle.storedTableName(),
                                new HoglakeDtos.LocalCommitRequest(
                                        handle.tableUuid(),
                                        handle.snapshotId(),
                                        addFiles,
                                        addDvs));
                    }
                });
                return null;
            });
            reader.pinnedTables().remove(handle.schemaTableName());
            return Optional.empty();
        }

        private void commitLocalAppend(ConnectorSession session, Reader reader, HoglakeWriteHandle handle, Collection<Slice> fragments)
        {
            List<HoglakeDtos.LocalAddFile> addFiles = decodeFragments(fragments).stream()
                    .sorted(comparing(HoglakeDtos.FileRegistration::path)
                            .thenComparingLong(HoglakeDtos.FileRegistration::recordCount)
                            .thenComparingLong(HoglakeDtos.FileRegistration::fileSizeBytes)
                            .thenComparingLong(HoglakeDtos.FileRegistration::footerSize))
                    .map(file -> toLocalAddFile(reader.context(), file))
                    .toList();
            if (addFiles.isEmpty()) {
                return;
            }
            discover(() -> {
                reader.clientFor(session, false).commitLocalTable(
                        handle.storedNamespace(),
                        handle.storedTableName(),
                        new HoglakeDtos.LocalCommitRequest(
                                handle.tableUuid(),
                                handle.snapshot(),
                                addFiles,
                                List.of()));
                return null;
            });
            reader.pinnedTables().remove(new SchemaTableName(handle.namespace(), handle.table()));
        }

        @Override
        public Optional<ConnectorTableHandle> applyUpdate(ConnectorSession session, ConnectorTableHandle handle, Map<ColumnHandle, Constant> assignments)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle table = validateLocalTableHandle(handle, reader);
            if (!table.remote() && canWriteLocal(reader.context(), table.schemaName())) {
                return Optional.empty();
            }
            throw writeDenied();
        }

        @Override
        public OptionalLong executeUpdate(ConnectorSession session, ConnectorTableHandle handle)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public Optional<ConnectorTableHandle> applyDelete(ConnectorSession session, ConnectorTableHandle handle)
        {
            Reader reader = reader(session, transaction);
            HoglakeTableHandle table = validateLocalTableHandle(handle, reader);
            if (!table.remote() && canWriteLocal(reader.context(), table.schemaName())) {
                return Optional.empty();
            }
            throw writeDenied();
        }

        @Override
        public OptionalLong executeDelete(ConnectorSession session, ConnectorTableHandle handle)
        {
            reader(session, transaction);
            throw writeDenied();
        }

        @Override
        public Optional<ConnectorTableCredentials> getTableCredentials(ConnectorSession session, ConnectorWritableTableHandle tableHandle)
        {
            Reader reader = reader(session, transaction);
            if (!scope.localWrite() || !reader.context().writable()) {
                throw writeDenied();
            }
            if (tableHandle instanceof HoglakeWriteHandle writeHandle) {
                scope.requireLocalWrite(reader.context(), writeHandle.namespace(), false);
            }
            else {
                throw scope.tableDenied(false);
            }
            return Optional.empty();
        }

        @Override
        public Optional<ConnectorTableCredentials> getTableCredentials(ConnectorSession session, ConnectorTableFunctionHandle tableFunctionHandle)
        {
            reader(session, transaction);
            throw writeDenied();
        }
    }

    private static final class DedicatedPageSourceProvider
            implements ConnectorPageSourceProvider
    {
        private final HoglakeReadSessionVerifier verifier;
        private final HoglakePageSourceProvider delegate;
        private final DedicatedSessionFileSystemFactory sessionFileSystems;
        private final Scope scope;

        private DedicatedPageSourceProvider(
                HoglakeReadSessionVerifier verifier,
                HoglakePageSourceProvider delegate,
                DedicatedSessionFileSystemFactory sessionFileSystems,
                Scope scope)
        {
            this.verifier = requireNonNull(verifier, "verifier is null");
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.sessionFileSystems = requireNonNull(sessionFileSystems, "sessionFileSystems is null");
            this.scope = requireNonNull(scope, "scope is null");
        }

        @Override
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorSplit split,
                ConnectorTableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                MemoryContext memoryContext)
        {
            HoglakeReadSessionContext context = verifier.verify(session);
            HoglakeTableHandle handle = scope.validate(table, context);
            if (!(split instanceof HoglakeSplit hoglakeSplit)) {
                throw scope.tableDenied(handle.remote());
            }
            if (handle.pushedAggregates().isPresent()) {
                if (!hoglakeSplit.isPushedAggregation()) {
                    throw scope.tableDenied(handle.remote());
                }
                return new HoglakeConstantPageSource(handle.pushedAggregates().orElseThrow(), columns);
            }

            scope.requireLocation(context, hoglakeSplit.path(), handle.remote());
            if (hoglakeSplit.deleteFilePath().isPresent()) {
                scope.requireLocation(context, hoglakeSplit.deleteFilePath().orElseThrow(), handle.remote());
            }

            HoglakeSplit localSplit = stripMetadataCount(hoglakeSplit);
            HoglakeTableHandle localTable = stripMetadataCount(handle);
            StorageSession storage = context.storage();
            String footerCacheScope = HoglakeParquetFooterCache.storageSessionScope(
                    "dedicated",
                    context.catalog(),
                    handle.remote(),
                    storage.accessKeyId(),
                    storage.secretAccessKey(),
                    storage.sessionToken());
            try {
                ConnectorPageSource pageSource = delegate.createPageSource(
                        transaction,
                        session,
                        localSplit,
                        localTable,
                        tableCredentials,
                        columns,
                        dynamicFilter,
                        memoryContext,
                        () -> sessionFileSystems.create(context),
                        footerCacheScope);
                return HoglakeStorageRedaction.redactPageSource(pageSource, HoglakeDedicatedReadPath::storageDenial);
            }
            catch (RuntimeException failure) {
                throw storageDenial(failure);
            }
        }
    }

    /**
     * File system factory that injects only verified JWT AWS session credentials.
     * Each returned file system enforces this path's storage grants on every file open.
     */
    private static final class DedicatedSessionFileSystemFactory
            implements TrinoFileSystemFactory
    {
        private final HoglakeReadSessionVerifier verifier;
        private final TrinoFileSystemFactory delegate;
        private final Scope scope;

        private DedicatedSessionFileSystemFactory(HoglakeReadSessionVerifier verifier, TrinoFileSystemFactory delegate, Scope scope)
        {
            this.verifier = requireNonNull(verifier, "verifier is null");
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.scope = requireNonNull(scope, "scope is null");
        }

        @Override
        public TrinoFileSystem create(ConnectorIdentity identity)
        {
            return create(verifier.verify(identity));
        }

        private TrinoFileSystem create(HoglakeReadSessionContext context)
        {
            StorageSession storage = context.storage();
            ImmutableMap.Builder<String, String> credentials = ImmutableMap.<String, String>builder()
                    .put(EXTRA_CREDENTIALS_ACCESS_KEY_PROPERTY, storage.accessKeyId())
                    .put(EXTRA_CREDENTIALS_SECRET_KEY_PROPERTY, storage.secretAccessKey())
                    .put(EXTRA_CREDENTIALS_SESSION_TOKEN_PROPERTY, storage.sessionToken());
            if (scope.localWrite() && context.writable()) {
                credentials.put(EXTRA_CREDENTIALS_EXCLUSIVE_CREATE_PROPERTY, "true");
            }
            TrinoFileSystem fileSystem = delegate.create(ConnectorIdentity.forUser("hoglake-dedicated-read")
                    .withExtraCredentials(credentials.buildOrThrow())
                    .build());
            return new AuthorizingFileSystem(fileSystem, context, scope);
        }
    }

    private static final class DedicatedPageSinkProvider
            implements ConnectorPageSinkProvider
    {
        private final HoglakeReadSessionVerifier verifier;
        private final HoglakePageSinkProvider delegate;
        private final Scope scope;

        private DedicatedPageSinkProvider(HoglakeReadSessionVerifier verifier, HoglakePageSinkProvider delegate, Scope scope)
        {
            this.verifier = requireNonNull(verifier, "verifier is null");
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.scope = requireNonNull(scope, "scope is null");
        }

        private void authorizeWrite(ConnectorSession session, String schemaName, String dataPath)
        {
            HoglakeReadSessionContext context = verifier.verify(session.getIdentity());
            scope.requireLocalWrite(context, schemaName, false);
            context.requirePrimaryWriteLocation(dataPath + "/probe.parquet", context.storage().region());
        }

        @Override
        public ConnectorPageSink createPageSink(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorOutputTableHandle outputTableHandle,
                Optional<ConnectorTableCredentials> tableCredentials,
                ConnectorPageSinkId pageSinkId)
        {
            HoglakeWriteHandle handle = (HoglakeWriteHandle) outputTableHandle;
            authorizeWrite(session, handle.namespace(), handle.dataPath());
            return delegate.createPageSink(transactionHandle, session, outputTableHandle, tableCredentials, pageSinkId);
        }

        @Override
        public ConnectorPageSink createPageSink(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorInsertTableHandle insertTableHandle,
                Optional<ConnectorTableCredentials> tableCredentials,
                ConnectorPageSinkId pageSinkId)
        {
            HoglakeWriteHandle handle = (HoglakeWriteHandle) insertTableHandle;
            authorizeWrite(session, handle.namespace(), handle.dataPath());
            return delegate.createPageSink(transactionHandle, session, insertTableHandle, tableCredentials, pageSinkId);
        }

        @Override
        public ConnectorMergeSink createMergeSink(
                ConnectorTransactionHandle transactionHandle,
                ConnectorSession session,
                ConnectorMergeTableHandle mergeHandle,
                Optional<ConnectorTableCredentials> tableCredentials,
                ConnectorPageSinkId pageSinkId,
                MemoryContext memoryContext)
        {
            HoglakeDeleteHandle handle = (HoglakeDeleteHandle) mergeHandle;
            authorizeWrite(session, handle.table().schemaName(), handle.dataPath());
            return delegate.createMergeSink(transactionHandle, session, mergeHandle, tableCredentials, pageSinkId, memoryContext);
        }
    }

    private static List<HoglakeDtos.ColumnDefinition> toLocalColumnDefinitions(List<ColumnMetadata> columns)
    {
        if (columns == null || columns.isEmpty()) {
            throw new TrinoException(CONSTRAINT_VIOLATION, "Table must define at least one column");
        }
        ImmutableList.Builder<HoglakeDtos.ColumnDefinition> result = ImmutableList.builder();
        for (ColumnMetadata column : columns) {
            if (column.isHidden()) {
                continue;
            }
            if (column.getComment() != null && !column.getComment().isEmpty()) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake local column comments are not supported");
            }
            if (!column.getProperties().isEmpty()) {
                throw new TrinoException(NOT_SUPPORTED, "Hoglake local column properties are not supported");
            }
            String name = column.getName();
            if (name == null || name.isBlank() || name.toLowerCase(ENGLISH).startsWith("_hog")) {
                throw new TrinoException(INVALID_COLUMN_REFERENCE, "Invalid column name: " + name);
            }
            result.add(HoglakeTypes.columnDefinition(name, column.getType(), column.isNullable()));
        }
        List<HoglakeDtos.ColumnDefinition> definitions = result.build();
        if (definitions.isEmpty()) {
            throw new TrinoException(CONSTRAINT_VIOLATION, "Table must define at least one column");
        }
        return definitions;
    }

    private void requireUnpartitionedLocalTable(Reader reader, ConnectorSession session, HoglakeTableHandle handle)
    {
        HoglakeDtos.Table table = discover(() -> reader.clientFor(session, false).getTable(handle.schemaName(), handle.tableName()))
                .orElseThrow(() -> new TableNotFoundException(new SchemaTableName(handle.schemaName(), handle.tableName())));
        if (!HoglakePartitioning.read(table.partitionSpec()).isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake local writes do not support partitioned tables yet");
        }
    }

    private void validateLocalScanFile(HoglakeReadSessionContext context, HoglakeDtos.ScanFile file)
    {
        if (file == null || file.dataFile() == null) {
            throw scope.tableDenied(false);
        }
        HoglakeDtos.DataFile dataFile = file.dataFile();
        scope.requireLocation(context, dataFile.path(), false);
        if (dataFile.fileSizeBytes() < 0) {
            throw scope.tableDenied(false);
        }
        HoglakeDtos.DeleteFile deleteFile = file.deleteFile();
        if (deleteFile != null) {
            scope.requireLocation(context, deleteFile.path(), false);
            if (deleteFile.dataFileId() != dataFile.dataFileId()) {
                throw scope.tableDenied(false);
            }
        }
    }

    private static List<HoglakeDtos.FileRegistration> decodeFragments(Collection<Slice> fragments)
    {
        ImmutableList.Builder<HoglakeDtos.FileRegistration> files = ImmutableList.builder();
        for (Slice fragment : fragments) {
            try {
                files.add(FRAGMENT_MAPPER.readValue(fragment.getBytes(), HoglakeDtos.FileRegistration.class));
            }
            catch (IOException e) {
                throw new TrinoException(HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE, "Failed to decode Hoglake write fragment", e);
            }
        }
        return files.build();
    }

    private static String tableWritePath(StorageGrant grant, String schemaName, String tableName)
    {
        String prefix = grant.path();
        String base = "s3://" + grant.bucket() + "/" + (prefix.endsWith("/") ? prefix : prefix + "/");
        return base + schemaName + "/" + tableName;
    }

    private static HoglakeDtos.LocalAddFile toLocalAddFile(HoglakeReadSessionContext context, HoglakeDtos.FileRegistration file)
    {
        context.requirePrimaryWriteLocation(file.path(), context.storage().region());
        return new HoglakeDtos.LocalAddFile(
                file.path(),
                file.fileSizeBytes(),
                file.recordCount(),
                file.footerSize() > 0 ? file.footerSize() : null);
    }

    private static HoglakeDtos.LocalAddDv toLocalAddDv(HoglakeReadSessionContext context, HoglakeDtos.DeleteRegistration dv)
    {
        context.requirePrimaryWriteLocation(dv.path(), context.storage().region());
        return new HoglakeDtos.LocalAddDv(
                dv.dataFileId(),
                dv.path(),
                dv.fileSizeBytes(),
                dv.deleteCount());
    }

    /**
     * Read-only file system wrapper that enforces this path's signed grants on every open.
     */
    private static final class AuthorizingFileSystem
            implements TrinoFileSystem
    {
        private final TrinoFileSystem delegate;
        private final HoglakeReadSessionContext context;
        private final Scope scope;

        private AuthorizingFileSystem(TrinoFileSystem delegate, HoglakeReadSessionContext context, Scope scope)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.context = requireNonNull(context, "context is null");
            this.scope = requireNonNull(scope, "scope is null");
        }

        private void authorize(Location location)
        {
            if (location == null) {
                throw targetDenied();
            }
            scope.requireAnyConfiguredLocation(context, location.toString());
        }

        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            authorize(location);
            return delegate.newInputFile(location);
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length)
        {
            authorize(location);
            return delegate.newInputFile(location, length);
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
        {
            authorize(location);
            return delegate.newInputFile(location, length, lastModified);
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            if (location == null || !scope.localWrite() || !context.writable()) {
                throw targetDenied();
            }
            context.requirePrimaryWriteLocation(location.toString(), context.storage().region());
            return delegate.newOutputFile(location);
        }

        @Override
        public void deleteFile(Location location)
        {
            throw targetDenied();
        }

        @Override
        public void deleteDirectory(Location location)
        {
            throw targetDenied();
        }

        @Override
        public void renameFile(Location source, Location target)
        {
            throw targetDenied();
        }

        @Override
        public FileIterator listFiles(Location location)
        {
            throw targetDenied();
        }

        @Override
        public Optional<Boolean> directoryExists(Location location)
        {
            throw targetDenied();
        }

        @Override
        public void createDirectory(Location location)
        {
            throw targetDenied();
        }

        @Override
        public void renameDirectory(Location source, Location target)
        {
            throw targetDenied();
        }

        @Override
        public Set<Location> listDirectories(Location location)
        {
            throw targetDenied();
        }

        @Override
        public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
        {
            throw targetDenied();
        }

        @Override
        public Metrics getMetrics()
        {
            return delegate.getMetrics();
        }
    }
}
