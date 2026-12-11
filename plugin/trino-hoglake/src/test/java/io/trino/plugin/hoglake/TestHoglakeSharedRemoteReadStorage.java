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

import com.google.common.collect.ImmutableMap;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures;
import io.trino.plugin.hoglake.testing.ConnectorTestFixtures.FileColumn;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.testing.TestingConnectorContext;
import io.trino.testing.TestingConnectorSession;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.trino.plugin.hoglake.HoglakeSharedSessionTestSupport.claims;
import static io.trino.plugin.hoglake.HoglakeSharedSessionTestSupport.config;
import static io.trino.plugin.hoglake.HoglakeSharedSessionTestSupport.keyPair;
import static io.trino.plugin.hoglake.HoglakeSharedSessionTestSupport.session;
import static io.trino.plugin.hoglake.HoglakeSharedSessionTestSupport.token;
import static io.trino.plugin.hoglake.HoglakeSharedSessionTestSupport.writeJwks;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static io.trino.spi.transaction.IsolationLevel.READ_COMMITTED;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The storage half of the shared read path, on a connector that only ever plays the
 * worker: it is handed a table handle and a split and never looked the table up. A
 * fake S3 records what reaches it and denies every request.
 */
final class TestHoglakeSharedRemoteReadStorage
{
    private static final String KEY_ID = "synthetic-storage-key";
    private static final String REGION = "us-east-1";
    private static final String CATALOG = "catalog-a";
    private static final String PRINCIPAL = "example.alice";
    private static final String USER = "example.mapped_alice";
    private static final String ACCESS_KEY = "SYNTHETICACCESSKEYID";
    private static final String SECRET_KEY = "synthetic-secret-key-never-sent";
    private static final String SESSION_TOKEN = "synthetic-session-token";
    private static final HoglakeColumnHandle COLUMN = new HoglakeColumnHandle("v", 1, BIGINT, true);

    @TempDir
    Path directory;

    @Test
    void testAWorkerReadsOnlyWithTheVerifiedTokensSession()
            throws Exception
    {
        KeyPair key = keyPair();
        Path jwks = directory.resolve("worker.jwks");
        writeJwks(jwks, key, KEY_ID);
        List<S3Request> s3Requests = new CopyOnWriteArrayList<>();
        HttpServer s3 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        s3.createContext("/", exchange -> deny(exchange, s3Requests));
        s3.start();
        Connector worker = new HoglakeConnectorFactory().create("synthetic-worker", properties(jwks, s3), new TestingConnectorContext());
        try {
            String jwt = token(key, KEY_ID, profileClaims(Instant.now(), "7"));
            ConnectorSession caller = sessionWithProperties(worker, jwt);
            HoglakeTableHandle team7 = table("team_7", true);

            // Refused before any storage request: no token, a token without the
            // session, a team the token does not hold, a table the server did not
            // call remote, another principal with the caller's token, a foreign key
            List<Runnable> refused = List.of(
                    () -> read(worker, session(USER, PRINCIPAL, null), team7),
                    () -> read(worker, session(USER, PRINCIPAL, token(key, KEY_ID, claims(CATALOG, PRINCIPAL, "route-a", Instant.now()))), team7),
                    () -> read(worker, caller, table("team_8", true)),
                    () -> read(worker, caller, table("team_7", false)),
                    () -> read(worker, caller, table("ns1", true)),
                    () -> read(worker, session("example.mapped_bob", "example.bob", jwt), team7),
                    () -> read(worker, session(USER, PRINCIPAL, token(keyPair(), KEY_ID, profileClaims(Instant.now(), "7"))), team7),
                    () -> read(worker, session(USER, PRINCIPAL, token(key, KEY_ID, profileClaims(Instant.now().minusSeconds(3600), "7"))), team7));
            for (int i = 0; i < refused.size(); i++) {
                Runnable attempt = refused.get(i);
                assertThatThrownBy(attempt::run)
                        .as("case %s", i)
                        .isInstanceOfSatisfying(TrinoException.class, failure ->
                                assertThat(failure.getErrorCode()).isIn(PERMISSION_DENIED.toErrorCode(), NOT_SUPPORTED.toErrorCode()));
            }
            assertThat(s3Requests).isEmpty();

            // The caller's read reaches S3 signed with the token's session, and the
            // denial is a permission error that names no token, credential or object
            assertThatThrownBy(() -> read(worker, caller, team7))
                    .isInstanceOfSatisfying(TrinoException.class, failure -> assertThat(failure.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()))
                    .hasMessage("Shared Hoglake storage session does not allow this read")
                    .hasNoCause()
                    .satisfies(failure -> {
                        StringWriter trace = new StringWriter();
                        failure.printStackTrace(new PrintWriter(trace));
                        assertThat(trace.toString()).doesNotContain(jwt, ACCESS_KEY, SECRET_KEY, SESSION_TOKEN, "synthetic-bucket", "data.parquet");
                    });
            assertThat(s3Requests).isNotEmpty().allSatisfy(request -> {
                assertThat(request.path()).isEqualTo("/synthetic-bucket/stream/team_id=7/data.parquet");
                assertThat(request.authorization()).contains("Credential=" + ACCESS_KEY + "/").contains("/" + REGION + "/s3/aws4_request");
                assertThat(request.securityToken()).isEqualTo(SESSION_TOKEN);
                assertThat(request.method()).isIn("GET", "HEAD");
            });
        }
        finally {
            worker.shutdown();
            s3.stop(0);
        }
    }

    @Test
    void testStorageDenialRedactsAllAccessDeniedExceptionTypes()
    {
        List<RuntimeException> failures = List.of(
                new TrinoException(
                        GENERIC_INTERNAL_ERROR,
                        "Failed to open parquet file: s3://synthetic-bucket/team_7/data.parquet",
                        new java.nio.file.AccessDeniedException("s3://synthetic-bucket/team_7/data.parquet")),
                new TrinoException(
                        GENERIC_INTERNAL_ERROR,
                        "Failed to open parquet file",
                        new AccessDeniedException("role denied for s3://synthetic-bucket/team_7/data.parquet")));
        for (RuntimeException failure : failures) {
            RuntimeException redacted = HoglakeSharedReadPath.storageDenial(failure);
            assertThat(redacted)
                    .isInstanceOfSatisfying(TrinoException.class, e ->
                            assertThat(e.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()))
                    .hasMessage("Shared Hoglake storage session does not allow this read")
                    .hasNoCause();
        }
    }

    @Test
    void testWorkerBodylessS3ForbiddenOnDeletionVectorHeadIsRedacted()
            throws Exception
    {
        KeyPair key = keyPair();
        Path jwks = directory.resolve("worker-dv-403.jwks");
        writeJwks(jwks, key, KEY_ID);
        byte[] parquetBytes = sampleParquet();
        String dataPath = "s3://synthetic-bucket/stream/team_id=7/data.parquet";
        String deletePath = "s3://synthetic-bucket/stream/team_id=7/data.puffin";
        HttpServer s3 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        s3.createContext("/", exchange -> {
            if (exchange.getRequestURI().getPath().equals("/synthetic-bucket/stream/team_id=7/data.parquet")) {
                serveBytes(exchange, parquetBytes);
                return;
            }
            // Bodyless HTTP 403 on HEAD surfaces as S3Exception(403), not AccessDeniedException
            try (exchange) {
                exchange.sendResponseHeaders(403, -1);
            }
        });
        s3.start();
        Connector worker = new HoglakeConnectorFactory().create("synthetic-worker", properties(jwks, s3), new TestingConnectorContext());
        try {
            String jwt = token(key, KEY_ID, profileClaims(Instant.now(), "7"));
            ConnectorSession caller = sessionWithProperties(worker, jwt);
            HoglakeTableHandle team7 = table("team_7", true);
            HoglakeSplit split = new HoglakeSplit(dataPath, parquetBytes.length, 3, Optional.of(deletePath), 1, Optional.of("puffin-dv"));

            // Both 8-arg and deprecated 7-arg createPageSource overloads must redact the 403
            for (boolean useMemoryContext : List.of(true, false)) {
                assertRedactedStorageDenial(
                        () -> readSplit(worker, caller, team7, split, useMemoryContext),
                        jwt,
                        "synthetic-bucket",
                        "data.parquet",
                        "data.puffin");
            }
        }
        finally {
            worker.shutdown();
            s3.stop(0);
        }
    }

    @Test
    void testWorkerLazyS3ForbiddenDuringGetNextSourcePageIsRedacted()
            throws Exception
    {
        KeyPair key = keyPair();
        Path jwks = directory.resolve("worker-lazy-403.jwks");
        writeJwks(jwks, key, KEY_ID);
        byte[] parquetBytes = sampleParquet();
        int footerLength = ByteBuffer.wrap(parquetBytes, parquetBytes.length - 8, Integer.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
        String dataPath = "s3://synthetic-bucket/stream/team_id=7/lazy.parquet";
        AtomicInteger getCount = new AtomicInteger();
        HttpServer s3 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        s3.createContext("/", exchange -> {
            // Allow the footer tail read during createPageSource, then deny column chunk reads
            if (getCount.incrementAndGet() == 1) {
                serveBytes(exchange, parquetBytes);
                return;
            }
            try (exchange) {
                exchange.sendResponseHeaders(403, -1);
            }
        });
        s3.start();
        Connector worker = new HoglakeConnectorFactory().create("synthetic-worker", properties(jwks, s3), new TestingConnectorContext());
        try {
            String jwt = token(key, KEY_ID, profileClaims(Instant.now(), "7"));
            ConnectorSession caller = sessionWithProperties(worker, jwt);
            HoglakeTableHandle team7 = table("team_7", true);
            // Non-whole-file range split disables small-file whole-file buffering so column chunks read lazily
            HoglakeSplit split = new HoglakeSplit(
                    0,
                    dataPath,
                    parquetBytes.length,
                    3,
                    Optional.empty(),
                    0,
                    Optional.empty(),
                    0,
                    parquetBytes.length - 1,
                    SplitWeight.standard(),
                    OptionalLong.of(footerLength),
                    Optional.empty());

            ConnectorTransactionHandle transaction = worker.beginTransaction(READ_COMMITTED, true, true);
            try (ConnectorPageSource source = worker.getPageSourceProvider().createPageSource(
                    transaction, caller, split, team7, Optional.empty(), List.<ColumnHandle>of(COLUMN), DynamicFilter.EMPTY, MemoryContext.NO_LIMIT)) {
                assertThat(getCount.get()).isEqualTo(1);
                assertRedactedStorageDenial(
                        () -> {
                            while (!source.isFinished()) {
                                SourcePage page = source.getNextSourcePage();
                                if (page != null) {
                                    page.getPage();
                                }
                            }
                        },
                        jwt,
                        "synthetic-bucket",
                        "lazy.parquet");
            }
        }
        finally {
            worker.shutdown();
            s3.stop(0);
        }
    }

    @Test
    void testWorkerFooterCacheHitsForSameCallerSessionAndIsolatesOtherCallers()
            throws Exception
    {
        KeyPair key = keyPair();
        Path jwks = directory.resolve("worker-footer-cache.jwks");
        writeJwks(jwks, key, KEY_ID);
        byte[] parquetBytes = sampleParquet();
        int footerLength = ByteBuffer.wrap(parquetBytes, parquetBytes.length - 8, Integer.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN)
                .getInt();
        String dataPath = "s3://synthetic-bucket/stream/team_id=7/cached.parquet";
        AtomicInteger callerATailReads = new AtomicInteger();
        AtomicInteger callerBRequests = new AtomicInteger();
        HttpServer s3 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        s3.createContext("/", exchange -> {
            String securityToken = exchange.getRequestHeaders().getFirst("x-amz-security-token");
            if ("other-session-token".equals(securityToken)) {
                callerBRequests.incrementAndGet();
                try (exchange) {
                    exchange.sendResponseHeaders(403, -1);
                }
                return;
            }
            if (exchange.getRequestMethod().equals("GET") && ("bytes=-" + (footerLength + 8)).equals(exchange.getRequestHeaders().getFirst("Range"))) {
                callerATailReads.incrementAndGet();
            }
            serveBytes(exchange, parquetBytes);
        });
        s3.start();
        Connector worker = new HoglakeConnectorFactory().create("synthetic-worker", properties(jwks, s3), new TestingConnectorContext());
        try {
            String jwtA = token(key, KEY_ID, profileClaims(Instant.now(), "7"));
            Map<String, Object> callerBClaims = profileClaims(Instant.now(), "7");
            @SuppressWarnings("unchecked")
            Map<String, Object> awsB = (Map<String, Object>) callerBClaims.get("aws");
            awsB.put("access_key_id", "other-access-key");
            awsB.put("secret_access_key", "other-secret-key");
            awsB.put("session_token", "other-session-token");
            String jwtB = token(key, KEY_ID, callerBClaims);

            ConnectorSession callerA = sessionWithProperties(worker, jwtA);
            ConnectorSession callerB = sessionWithProperties(worker, jwtB);
            HoglakeTableHandle team7 = table("team_7", true);
            HoglakeSplit split = new HoglakeSplit(
                    77L,
                    dataPath,
                    parquetBytes.length,
                    3,
                    Optional.empty(),
                    0,
                    Optional.empty(),
                    0,
                    parquetBytes.length - 1,
                    SplitWeight.standard(),
                    OptionalLong.of(footerLength),
                    Optional.empty());

            ConnectorTransactionHandle tx1 = worker.beginTransaction(READ_COMMITTED, true, true);
            try (ConnectorPageSource first = worker.getPageSourceProvider().createPageSource(
                    tx1, callerA, split, team7, Optional.empty(), List.<ColumnHandle>of(COLUMN), DynamicFilter.EMPTY, MemoryContext.NO_LIMIT)) {
                assertThat(first.getMetrics().getMetrics().get(HoglakePageSource.FOOTER_CACHE_MISSES)).isEqualTo(new LongCount(1));
                assertThat(first.getMetrics().getMetrics().get(HoglakePageSource.FOOTER_CACHE_HITS)).isEqualTo(new LongCount(0));
            }
            assertThat(callerATailReads.get()).isEqualTo(1);

            // Second split for the same caller storage session reuses the parsed footer without a second S3 tail read.
            ConnectorTransactionHandle tx2 = worker.beginTransaction(READ_COMMITTED, true, true);
            try (ConnectorPageSource second = worker.getPageSourceProvider().createPageSource(
                    tx2, callerA, split, team7, Optional.empty(), List.<ColumnHandle>of(COLUMN), DynamicFilter.EMPTY, MemoryContext.NO_LIMIT)) {
                assertThat(second.getMetrics().getMetrics().get(HoglakePageSource.FOOTER_CACHE_HITS)).isEqualTo(new LongCount(1));
                assertThat(second.getMetrics().getMetrics().get(HoglakePageSource.FOOTER_CACHE_MISSES)).isEqualTo(new LongCount(0));
            }
            assertThat(callerATailReads.get()).isEqualTo(1);

            // A different caller storage session must miss the cache, hit S3, and fail closed when S3 denies access.
            ConnectorTransactionHandle tx3 = worker.beginTransaction(READ_COMMITTED, true, true);
            assertRedactedStorageDenial(
                    () -> worker.getPageSourceProvider().createPageSource(
                            tx3, callerB, split, team7, Optional.empty(), List.<ColumnHandle>of(COLUMN), DynamicFilter.EMPTY, MemoryContext.NO_LIMIT),
                    jwtB,
                    "synthetic-bucket",
                    "cached.parquet");
            assertThat(callerBRequests.get()).isGreaterThanOrEqualTo(1);
        }
        finally {
            worker.shutdown();
            s3.stop(0);
        }
    }

    private static ConnectorSession sessionWithProperties(Connector worker, String jwt)
    {
        ConnectorIdentity identity = ConnectorIdentity.forUser(USER)
                .withPrincipal(new BasicPrincipal(PRINCIPAL))
                .withExtraCredentials(Map.of(HoglakeSharedSessionVerifier.SESSION_TOKEN, jwt))
                .build();
        return TestingConnectorSession.builder()
                .setIdentity(identity)
                .setPropertyMetadata(worker.getSessionProperties())
                .build();
    }

    private static byte[] sampleParquet()
    {
        return ConnectorTestFixtures.writeParquet(List.of(new FileColumn(
                Types.optional(PrimitiveTypeName.INT64).id(1).named("v"),
                BIGINT,
                Arrays.asList(10L, 20L, 30L))));
    }

    private static void assertRedactedStorageDenial(Runnable action, String jwt, String... forbidden)
    {
        assertThatThrownBy(action::run)
                .isInstanceOfSatisfying(TrinoException.class, failure ->
                        assertThat(failure.getErrorCode()).isEqualTo(PERMISSION_DENIED.toErrorCode()))
                .hasMessage("Shared Hoglake storage session does not allow this read")
                .hasNoCause()
                .satisfies(failure -> {
                    StringWriter trace = new StringWriter();
                    failure.printStackTrace(new PrintWriter(trace));
                    assertThat(trace.toString()).doesNotContain(jwt, ACCESS_KEY, SECRET_KEY, SESSION_TOKEN);
                    for (String token : forbidden) {
                        assertThat(trace.toString()).doesNotContain(token);
                    }
                });
    }

    private static void serveBytes(HttpExchange exchange, byte[] data)
            throws IOException
    {
        try (exchange) {
            if (exchange.getRequestMethod().equals("HEAD")) {
                exchange.getResponseHeaders().set("Content-Length", Integer.toString(data.length));
                exchange.sendResponseHeaders(200, -1);
                return;
            }
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (range != null) {
                Matcher suffixMatcher = Pattern.compile("bytes=-(\\d+)").matcher(range);
                if (suffixMatcher.matches()) {
                    int suffix = Integer.parseInt(suffixMatcher.group(1));
                    int start = Math.max(0, data.length - suffix);
                    int end = data.length - 1;
                    byte[] slice = Arrays.copyOfRange(data, start, end + 1);
                    exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + data.length);
                    exchange.sendResponseHeaders(206, slice.length);
                    exchange.getResponseBody().write(slice);
                    return;
                }
                Matcher matcher = Pattern.compile("bytes=(\\d+)-(\\d*)").matcher(range);
                if (matcher.matches()) {
                    int start = Integer.parseInt(matcher.group(1));
                    int end = matcher.group(2).isEmpty() ? data.length - 1 : Math.min(Integer.parseInt(matcher.group(2)), data.length - 1);
                    byte[] slice = Arrays.copyOfRange(data, start, end + 1);
                    exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + end + "/" + data.length);
                    exchange.sendResponseHeaders(206, slice.length);
                    exchange.getResponseBody().write(slice);
                    return;
                }
            }
            exchange.sendResponseHeaders(200, data.length);
            exchange.getResponseBody().write(data);
        }
    }

    private static void readSplit(Connector worker, ConnectorSession session, HoglakeTableHandle table, HoglakeSplit split, boolean withMemoryContext)
    {
        ConnectorTransactionHandle transaction = worker.beginTransaction(READ_COMMITTED, true, true);
        try (ConnectorPageSource source = withMemoryContext
                ? worker.getPageSourceProvider().createPageSource(
                transaction, session, split, table, Optional.empty(), List.<ColumnHandle>of(COLUMN), DynamicFilter.EMPTY, MemoryContext.NO_LIMIT)
                : worker.getPageSourceProvider().createPageSource(
                transaction, session, split, table, Optional.empty(), List.<ColumnHandle>of(COLUMN), DynamicFilter.EMPTY)) {
            while (!source.isFinished()) {
                SourcePage page = source.getNextSourcePage();
                if (page != null) {
                    page.getPage();
                }
            }
        }
        catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static void read(Connector worker, ConnectorSession session, HoglakeTableHandle table)
    {
        ConnectorTransactionHandle transaction = worker.beginTransaction(READ_COMMITTED, true, true);
        HoglakeSplit split = new HoglakeSplit("s3://synthetic-bucket/stream/team_id=7/data.parquet", 4096, 10, Optional.empty(), 0);
        try (ConnectorPageSource source = worker.getPageSourceProvider().createPageSource(
                transaction, session, split, table, Optional.empty(), List.<ColumnHandle>of(COLUMN), DynamicFilter.EMPTY, MemoryContext.NO_LIMIT)) {
            while (!source.isFinished()) {
                SourcePage page = source.getNextSourcePage();
                if (page != null) {
                    page.getPage();
                }
            }
        }
        catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    private static HoglakeTableHandle table(String schema, boolean remote)
    {
        return new HoglakeTableHandle(schema, "events", 9001, "uuid-events", List.of(COLUMN), TupleDomain.all(), List.of(), List.of(), false, OptionalLong.empty(), remote);
    }

    private static Map<String, String> properties(Path jwks, HttpServer s3)
    {
        HoglakeSharedConfig config = config(jwks, URI.create("http://127.0.0.1:9"));
        return ImmutableMap.<String, String>builder()
                .put("hoglake.multi-tenant", "true")
                .put("hoglake.uri", config.getUri().toString())
                .put("hoglake.shared.jwks-file", config.getJwksFile().getPath())
                .put("hoglake.shared.issuer", config.getIssuer())
                .put("hoglake.shared.backend-bindings", config.getBackendBindings())
                .put("hoglake.shared.remote-read", "true")
                .put("s3.endpoint", "http://127.0.0.1:" + s3.getAddress().getPort())
                .put("s3.path-style-access", "true")
                .put("s3.region", REGION)
                .buildOrThrow();
    }

    private static Map<String, Object> profileClaims(Instant now, String team)
    {
        Map<String, Object> claims = claims(CATALOG, PRINCIPAL, "route-a", now);
        claims.put("prd", new LinkedHashMap<>(Map.of("team_id", new LinkedHashMap<>(Map.of(team, "read")))));
        claims.put("profile", "storage-session");
        claims.put("version", 1);
        claims.put("purpose", "user-session");
        claims.put("primary_catalog", CATALOG);
        claims.put("remote_schemas", Map.of("team", List.of("read")));
        Map<String, Object> aws = new LinkedHashMap<>();
        aws.put("access_key_id", ACCESS_KEY);
        aws.put("secret_access_key", SECRET_KEY);
        aws.put("session_token", SESSION_TOKEN);
        aws.put("region", REGION);
        aws.put("expires_at", ((Number) claims.get("exp")).longValue() + 60);
        claims.put("aws", aws);
        return claims;
    }

    private static void deny(HttpExchange exchange, List<S3Request> requests)
            throws IOException
    {
        try (exchange) {
            requests.add(new S3Request(
                    exchange.getRequestMethod(),
                    exchange.getRequestURI().getPath(),
                    exchange.getRequestHeaders().getFirst("Authorization"),
                    exchange.getRequestHeaders().getFirst("x-amz-security-token")));
            byte[] body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>".getBytes(UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/xml");
            if (exchange.getRequestMethod().equals("HEAD")) {
                exchange.sendResponseHeaders(403, -1);
                return;
            }
            exchange.sendResponseHeaders(403, body.length);
            exchange.getResponseBody().write(body);
        }
    }

    private record S3Request(String method, String path, String authorization, String securityToken) {}
}
