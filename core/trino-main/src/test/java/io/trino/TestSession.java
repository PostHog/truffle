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
package io.trino;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.airlift.tracing.SpanSerialization.SpanDeserializer;
import io.airlift.tracing.SpanSerialization.SpanSerializer;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.metadata.SessionPropertyManager;
import io.trino.spi.QueryId;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.CatalogVersion;
import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.Identity;
import io.trino.spi.security.SelectedRole;
import io.trino.spi.type.TimeZoneKey;
import io.trino.transaction.TransactionId;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY;
import static io.trino.connector.CatalogHandle.createRootCatalogHandle;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSession
{
    private static final String CALLER_JWT_CREDENTIAL = "internal$hoglake_session_jwt";
    private static final String FIRST_CALLER_JWT = "synthetic-header-a.synthetic-payload-a.synthetic-signature-a";
    private static final String SECOND_CALLER_JWT = "synthetic-header-b.synthetic-payload-b.synthetic-signature-b";
    private static final String CALLER_TOKEN_CREDENTIAL = "internal$caller_token";
    private static final String CALLER_TOKEN_TYPE_CREDENTIAL = "internal$caller_token_type";
    private static final String CALLER_TOKEN_CATALOGS_CREDENTIAL = "internal$caller_token_catalogs";
    private static final String CALLER_ACCESS_TOKEN = "synthetic-header-c.synthetic-payload-c.synthetic-signature-c";
    private static final String FIRST_ORDINARY_CREDENTIAL = "synthetic-storage-secret-a";
    private static final String SECOND_ORDINARY_CREDENTIAL = "synthetic-storage-secret-b";

    @Test
    public void testSetCatalogProperty()
    {
        Session session = Session.builder(testSessionBuilder().build())
                .setCatalogSessionProperty("some_catalog", "first_property", "some_value")
                .build();

        assertThat(session.getCatalogProperties())
                .isEqualTo(Map.of("some_catalog", Map.of("first_property", "some_value")));
    }

    @Test
    public void testBuildWithCatalogProperty()
    {
        Session session = Session.builder(testSessionBuilder().build())
                .setCatalogSessionProperty("some_catalog", "first_property", "some_value")
                .build();
        session = Session.builder(session)
                .build();

        assertThat(session.getCatalogProperties())
                .isEqualTo(Map.of("some_catalog", Map.of("first_property", "some_value")));
    }

    @Test
    public void testAddSecondCatalogProperty()
    {
        Session session = Session.builder(testSessionBuilder().build())
                .setCatalogSessionProperty("some_catalog", "first_property", "some_value")
                .build();
        session = Session.builder(session)
                .setCatalogSessionProperty("some_catalog", "second_property", "another_value")
                .build();

        assertThat(session.getCatalogProperties())
                .isEqualTo(Map.of("some_catalog", Map.of(
                        "first_property", "some_value",
                        "second_property", "another_value")));
    }

    @Test
    public void testCallerCredentialExcludedFromSessionRepresentation()
    {
        JsonCodec<SessionRepresentation> codec = new JsonCodecFactory(
                new JsonMapperProvider()
                        .withJsonSerializers(ImmutableMap.of(Span.class, new SpanSerializer(OpenTelemetry.noop())))
                        .withJsonDeserializers(ImmutableMap.of(Span.class, new SpanDeserializer(OpenTelemetry.noop())))
                        .get())
                .jsonCodec(SessionRepresentation.class);
        var sessionPropertyManager = new SessionPropertyManager();

        for (Session session : callerCredentialSessions()) {
            SessionRepresentation representation = session.toSessionRepresentation();
            String json = codec.toJson(representation);
            assertThat(json).doesNotContain(
                    CALLER_JWT_CREDENTIAL,
                    CALLER_TOKEN_CREDENTIAL,
                    CALLER_TOKEN_TYPE_CREDENTIAL,
                    CALLER_ACCESS_TOKEN,
                    FIRST_CALLER_JWT,
                    SECOND_CALLER_JWT,
                    FIRST_ORDINARY_CREDENTIAL,
                    SECOND_ORDINARY_CREDENTIAL);
            assertThat(ImmutableList.of(
                    session.toString(),
                    session.getIdentity().toString(),
                    session.getIdentity().toConnectorIdentity().toString()))
                    .allSatisfy(value -> assertThat(value).doesNotContain(
                            CALLER_ACCESS_TOKEN,
                            FIRST_CALLER_JWT,
                            SECOND_CALLER_JWT,
                            FIRST_ORDINARY_CREDENTIAL,
                            SECOND_ORDINARY_CREDENTIAL));

            SessionRepresentation restoredRepresentation = codec.fromJson(json);
            assertThat(restoredRepresentation.getUser()).isEqualTo(session.getUser());
            assertThat(restoredRepresentation.getGroups()).isEqualTo(session.getIdentity().getGroups());
            assertThat(restoredRepresentation.toIdentity().getExtraCredentials()).isEmpty();
            Session restoredWithoutCredentials = restoredRepresentation.toSession(sessionPropertyManager);
            assertThat(restoredWithoutCredentials.getIdentity().getExtraCredentials()).isEmpty();
            assertThat(restoredWithoutCredentials.getOriginalIdentity().getExtraCredentials()).isEmpty();
        }
    }

    @Test
    public void testCallerCredentialWorkerRestorationAndConnectorIdentity()
    {
        var sessionPropertyManager = new SessionPropertyManager();
        var catalogHandle = createRootCatalogHandle(new CatalogName("hoglake"), new CatalogVersion("test"));

        for (Session session : callerCredentialSessions()) {
            Map<String, String> credentials = session.getIdentity().getExtraCredentials();
            Session workerSession = session.toSessionRepresentation()
                    .toSession(sessionPropertyManager, credentials, Optional.empty());

            assertThat(workerSession.getUser()).isEqualTo(session.getUser());
            assertThat(workerSession.getIdentity().getPrincipal()).isEqualTo(session.getIdentity().getPrincipal());
            assertThat(workerSession.getIdentity().getGroups()).isEqualTo(session.getIdentity().getGroups());
            assertThat(workerSession.getIdentity().getExtraCredentials()).containsExactlyInAnyOrderEntriesOf(credentials);
            assertThat(workerSession.getOriginalIdentity().getExtraCredentials()).containsExactlyInAnyOrderEntriesOf(credentials);
            assertThat(session.getOriginalIdentity().getExtraCredentials()).isEmpty();

            for (Session connectorSessionSource : ImmutableList.of(session, workerSession)) {
                assertThat(connectorSessionSource.getIdentity().toConnectorIdentity().getExtraCredentials())
                        .containsExactlyInAnyOrderEntriesOf(credentials);
                assertThat(connectorSessionSource.getIdentity().toConnectorIdentity("hoglake").getExtraCredentials())
                        .containsExactlyInAnyOrderEntriesOf(credentials);
                // A connector session holds the forwarded caller token only for a catalog
                // it is forwarded to, never the list of them, and the Hoglake session JWT
                // only for the hoglake catalog
                assertThat(connectorSessionSource.toConnectorSession().getIdentity().getExtraCredentials())
                        .containsExactlyInAnyOrderEntriesOf(without(credentials, ImmutableSet.of(CALLER_TOKEN_CREDENTIAL, CALLER_TOKEN_TYPE_CREDENTIAL, CALLER_TOKEN_CATALOGS_CREDENTIAL, CALLER_JWT_CREDENTIAL)));
                assertThat(connectorSessionSource.toConnectorSession(catalogHandle).getIdentity().getExtraCredentials())
                        .containsExactlyInAnyOrderEntriesOf(without(credentials, ImmutableSet.of(CALLER_TOKEN_CATALOGS_CREDENTIAL)));
            }
        }
    }

    @Test
    public void testCallerCredentialRemovedForDerivedIdentities()
    {
        Identity originalIdentity = mappedCallerIdentity();
        Session session = testSessionBuilder()
                .setIdentity(originalIdentity)
                .setOriginalIdentity(originalIdentity)
                .build();
        Identity definerIdentity = Identity.from(originalIdentity)
                .withUser("view_owner")
                .withGroups(ImmutableSet.of("view_group"))
                .withEnabledRoles(ImmutableSet.of("view_system_role"))
                .build();
        Session definerSession = session.createViewSession(
                Optional.of("hoglake"),
                Optional.of("test_schema"),
                definerIdentity,
                ImmutableList.of());
        Session impersonatedSession = Session.builder(session)
                .setIdentity(Identity.from(originalIdentity).withUser("impersonated_user").build())
                .build();
        Map<String, String> expectedCredentials = ImmutableMap.of(
                "internal$unrelated", "synthetic-internal-secret",
                "storage_token", FIRST_ORDINARY_CREDENTIAL);

        for (Session derivedSession : ImmutableList.of(definerSession, impersonatedSession)) {
            assertThat(derivedSession.getUser()).isNotEqualTo(derivedSession.getOriginalIdentity().getUser());
            assertConnectorProjections(derivedSession, expectedCredentials);
        }
        assertConnectorProjections(session, originalIdentity.getExtraCredentials());
    }

    @Test
    public void testCallerCredentialPreservedForMappedIdentity()
    {
        Identity identity = mappedCallerIdentity();
        Session session = testSessionBuilder()
                .setIdentity(identity)
                .setOriginalIdentity(identity)
                .build();

        assertThat(identity.getPrincipal().orElseThrow().getName()).isEqualTo("example.alice");
        assertThat(identity.getUser()).isEqualTo("example.mapped_alice");
        assertConnectorProjections(session, identity.getExtraCredentials());
    }

    @Test
    public void testMissingCallerCredentialNotRestoredFromOriginalIdentity()
    {
        Identity originalIdentity = mappedCallerIdentity();
        Map<String, String> credentials = ImmutableMap.of(
                "internal$unrelated", "synthetic-internal-secret",
                "storage_token", FIRST_ORDINARY_CREDENTIAL);

        for (String user : ImmutableList.of(originalIdentity.getUser(), "view_owner")) {
            Session session = testSessionBuilder()
                    .setIdentity(Identity.from(originalIdentity)
                            .withUser(user)
                            .withExtraCredentials(credentials)
                            .build())
                    .setOriginalIdentity(originalIdentity)
                    .build();

            assertThat(session.getOriginalIdentity().getExtraCredentials()).containsKey(CALLER_JWT_CREDENTIAL);
            assertConnectorProjections(session, credentials);
        }
    }

    @Test
    public void testCredentialFreeDerivedIdentity()
    {
        Session session = testSessionBuilder()
                .setIdentity(Identity.ofUser("view_owner"))
                .setOriginalIdentity(Identity.ofUser("original_user"))
                .build();

        assertConnectorProjections(session, ImmutableMap.of());
    }

    @Test
    public void testCreateViewSession()
    {
        Optional<String> catalog = Optional.of("test_catalog");
        Optional<String> schema = Optional.of("test_schema");
        QueryId queryId = new QueryId("test_query_id");
        TransactionId transactionId = TransactionId.create();
        Identity identity = new Identity.Builder("test_user").build();
        Identity originalIdentity = new Identity.Builder("test_original_user").build();
        Optional<String> source = Optional.of("test_source");
        TimeZoneKey timeZoneKey = TimeZoneKey.UTC_KEY;
        Locale locale = Locale.ENGLISH;
        Optional<String> remoteUserAddress = Optional.of("1.1.1.1");
        Optional<String> userAgent = Optional.of("test_agent");
        Optional<String> clientInfo = Optional.of("test_client_info");
        Optional<String> traceToken = Optional.of("test_trace_token");
        Instant start = Instant.ofEpochMilli(2L);

        Session originalSession = Session.builder(testSessionBuilder().build())
                .setQueryId(queryId)
                .setTransactionId(transactionId)
                .setOriginalIdentity(originalIdentity)
                .setSource(source)
                .setTimeZoneKey(timeZoneKey)
                .setLocale(locale)
                .setRemoteUserAddress(remoteUserAddress)
                .setUserAgent(userAgent)
                .setClientInfo(clientInfo)
                .setTraceToken(traceToken)
                .setStart(start)
                .build();

        Session viewSession = originalSession.createViewSession(catalog, schema, identity, ImmutableList.of());

        assertThat(viewSession).isNotNull();
        assertThat(viewSession.getQueryId()).isEqualTo(queryId);
        assertThat(viewSession.getTransactionId()).isEqualTo(Optional.of(transactionId));
        assertThat(viewSession.getOriginalIdentity()).isEqualTo(originalIdentity);
        assertThat(viewSession.getSource()).isEqualTo(source);
        assertThat(viewSession.getTimeZoneKey()).isEqualTo(timeZoneKey);
        assertThat(viewSession.getLocale()).isEqualTo(locale);
        assertThat(viewSession.getRemoteUserAddress()).isEqualTo(remoteUserAddress);
        assertThat(viewSession.getUserAgent()).isEqualTo(userAgent);
        assertThat(viewSession.getClientInfo()).isEqualTo(clientInfo);
        assertThat(viewSession.getTraceToken()).isEqualTo(traceToken);
        assertThat(viewSession.getStart()).isEqualTo(start);
    }

    private static Identity mappedCallerIdentity()
    {
        return Identity.forUser("example.mapped_alice")
                .withPrincipal(new BasicPrincipal("example.alice"))
                .withGroups(ImmutableSet.of("caller_group"))
                .withEnabledRoles(ImmutableSet.of("caller_system_role"))
                .withConnectorRole("hoglake", new SelectedRole(SelectedRole.Type.ROLE, Optional.of("catalog_role")))
                .withExtraCredentials(ImmutableMap.of(
                        CALLER_JWT_CREDENTIAL, FIRST_CALLER_JWT,
                        CALLER_TOKEN_CREDENTIAL, CALLER_ACCESS_TOKEN,
                        CALLER_TOKEN_TYPE_CREDENTIAL, "urn:ietf:params:oauth:token-type:access_token",
                        CALLER_TOKEN_CATALOGS_CREDENTIAL, "hoglake",
                        "internal$unrelated", "synthetic-internal-secret",
                        "storage_token", FIRST_ORDINARY_CREDENTIAL))
                .build();
    }

    private static void assertConnectorProjections(Session session, Map<String, String> expectedCredentials)
    {
        var catalogHandle = createRootCatalogHandle(new CatalogName("hoglake"), new CatalogVersion("test"));
        Session workerSession = session.toSessionRepresentation()
                .toSession(new SessionPropertyManager(), session.getIdentity().getExtraCredentials(), Optional.empty());
        assertThat(workerSession.getUser()).isEqualTo(session.getUser());
        assertThat(workerSession.getOriginalIdentity().getUser()).isEqualTo(session.getOriginalIdentity().getUser());

        for (Session source : ImmutableList.of(session, workerSession)) {
            Identity identity = source.getIdentity();
            Identity originalIdentity = source.getOriginalIdentity();
            Map<String, String> credentials = ImmutableMap.copyOf(identity.getExtraCredentials());
            Map<String, String> originalCredentials = ImmutableMap.copyOf(originalIdentity.getExtraCredentials());
            ConnectorIdentity connectorIdentity = source.toConnectorSession().getIdentity();
            ConnectorIdentity catalogConnectorIdentity = source.toConnectorSession(catalogHandle).getIdentity();

            assertThat(connectorIdentity.getConnectorRole()).isEmpty();
            assertThat(catalogConnectorIdentity.getConnectorRole())
                    .isEqualTo(Optional.ofNullable(identity.getCatalogRoles().get("hoglake")));
            for (ConnectorIdentity projectedIdentity : ImmutableList.of(connectorIdentity, catalogConnectorIdentity)) {
                assertThat(projectedIdentity.getUser()).isEqualTo(identity.getUser());
                assertThat(projectedIdentity.getPrincipal()).isEqualTo(identity.getPrincipal());
                assertThat(projectedIdentity.getGroups()).isEqualTo(identity.getGroups());
                assertThat(projectedIdentity.getEnabledSystemRoles()).isEqualTo(identity.getEnabledRoles());
            }
            // The forwarded caller token reaches only the catalogs it is forwarded to, the
            // list of them reaches no connector, and the Hoglake session JWT reaches only
            // the hoglake catalog
            assertThat(catalogConnectorIdentity.getExtraCredentials()).containsExactlyInAnyOrderEntriesOf(
                    without(expectedCredentials, ImmutableSet.of(CALLER_TOKEN_CATALOGS_CREDENTIAL)));
            assertThat(connectorIdentity.getExtraCredentials()).containsExactlyInAnyOrderEntriesOf(
                    without(expectedCredentials, ImmutableSet.of(CALLER_TOKEN_CREDENTIAL, CALLER_TOKEN_TYPE_CREDENTIAL, CALLER_TOKEN_CATALOGS_CREDENTIAL, CALLER_JWT_CREDENTIAL)));

            assertThat(source.getIdentity()).isSameAs(identity);
            assertThat(source.getOriginalIdentity()).isSameAs(originalIdentity);
            assertThat(identity.getExtraCredentials()).containsExactlyInAnyOrderEntriesOf(credentials);
            assertThat(originalIdentity.getExtraCredentials()).containsExactlyInAnyOrderEntriesOf(originalCredentials);
        }
    }

    @Test
    public void testCallerTokenReachesOnlyItsCatalogs()
    {
        Session session = callerCredentialSession("example.alice", ImmutableMap.of(
                CALLER_TOKEN_CREDENTIAL, CALLER_ACCESS_TOKEN,
                CALLER_TOKEN_TYPE_CREDENTIAL, "urn:ietf:params:oauth:token-type:access_token",
                CALLER_TOKEN_CATALOGS_CREDENTIAL, "lake,gigahog",
                "storage_token", FIRST_ORDINARY_CREDENTIAL));
        for (String catalog : List.of("lake", "gigahog")) {
            assertThat(session.toConnectorSession(createRootCatalogHandle(new CatalogName(catalog), new CatalogVersion("test"))).getIdentity().getExtraCredentials())
                    .isEqualTo(ImmutableMap.of(
                            CALLER_TOKEN_CREDENTIAL, CALLER_ACCESS_TOKEN,
                            CALLER_TOKEN_TYPE_CREDENTIAL, "urn:ietf:params:oauth:token-type:access_token",
                            "storage_token", FIRST_ORDINARY_CREDENTIAL));
        }
        // Any other catalog, such as a JDBC catalog reading a named credential, and a
        // session of no catalog, get none of it
        for (String catalog : List.of("postgresql", "lakehouse", "lak")) {
            assertThat(session.toConnectorSession(createRootCatalogHandle(new CatalogName(catalog), new CatalogVersion("test"))).getIdentity().getExtraCredentials())
                    .isEqualTo(ImmutableMap.of("storage_token", FIRST_ORDINARY_CREDENTIAL));
        }
        assertThat(session.toConnectorSession().getIdentity().getExtraCredentials())
                .isEqualTo(ImmutableMap.of("storage_token", FIRST_ORDINARY_CREDENTIAL));

        // A token forwarded to no catalog list at all reaches none
        Session unlisted = callerCredentialSession("example.alice", ImmutableMap.of(
                CALLER_TOKEN_CREDENTIAL, CALLER_ACCESS_TOKEN,
                CALLER_TOKEN_TYPE_CREDENTIAL, "urn:ietf:params:oauth:token-type:access_token"));
        assertThat(unlisted.toConnectorSession(createRootCatalogHandle(new CatalogName("lake"), new CatalogVersion("test"))).getIdentity().getExtraCredentials())
                .isEmpty();
    }

    private static Map<String, String> without(Map<String, String> credentials, Set<String> names)
    {
        return credentials.entrySet().stream()
                .filter(entry -> !names.contains(entry.getKey()))
                .collect(toImmutableMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    private static List<Session> callerCredentialSessions()
    {
        Session firstCaller = callerCredentialSession("example.alice", ImmutableMap.of(
                CALLER_JWT_CREDENTIAL, FIRST_CALLER_JWT,
                CALLER_TOKEN_CREDENTIAL, CALLER_ACCESS_TOKEN,
                CALLER_TOKEN_TYPE_CREDENTIAL, "urn:ietf:params:oauth:token-type:jwt",
                CALLER_TOKEN_CATALOGS_CREDENTIAL, "hoglake",
                "storage_token", FIRST_ORDINARY_CREDENTIAL));
        Session secondCaller = callerCredentialSession("example.bob", ImmutableMap.of(
                CALLER_JWT_CREDENTIAL, SECOND_CALLER_JWT,
                "storage_token", SECOND_ORDINARY_CREDENTIAL));
        Session credentialFreeCaller = callerCredentialSession("example.carol", ImmutableMap.of());
        return ImmutableList.of(firstCaller, credentialFreeCaller, secondCaller, credentialFreeCaller, firstCaller);
    }

    @Test
    public void testWithoutCallerTokenRemovesTheHoglakeSessionJwt()
    {
        // A password login carries the JWT without any forwarded caller token
        Session session = callerCredentialSession("example.alice", ImmutableMap.of(
                CALLER_JWT_CREDENTIAL, FIRST_CALLER_JWT,
                "storage_token", FIRST_ORDINARY_CREDENTIAL));
        Session stripped = session.withoutCallerToken();
        assertThat(stripped.getIdentity().getExtraCredentials()).isEqualTo(ImmutableMap.of("storage_token", FIRST_ORDINARY_CREDENTIAL));
        assertThat(stripped.getOriginalIdentity().getExtraCredentials()).isEmpty();

        // A restored worker session can carry the JWT only in the original identity
        Identity effective = Identity.from(session.getIdentity())
                .withExtraCredentials(ImmutableMap.of("storage_token", FIRST_ORDINARY_CREDENTIAL))
                .build();
        Session originalOnly = Session.builder(session)
                .setIdentity(effective)
                .setOriginalIdentity(Identity.from(effective)
                        .withExtraCredentials(ImmutableMap.of(CALLER_JWT_CREDENTIAL, FIRST_CALLER_JWT, "storage_token", FIRST_ORDINARY_CREDENTIAL))
                        .build())
                .build();
        stripped = originalOnly.withoutCallerToken();
        assertThat(stripped).isNotSameAs(originalOnly);
        assertThat(stripped.getIdentity().getExtraCredentials()).isEqualTo(ImmutableMap.of("storage_token", FIRST_ORDINARY_CREDENTIAL));
        assertThat(stripped.getOriginalIdentity().getExtraCredentials()).isEqualTo(ImmutableMap.of("storage_token", FIRST_ORDINARY_CREDENTIAL));
    }

    private static Session callerCredentialSession(String user, Map<String, String> credentials)
    {
        Identity identity = Identity.forUser(user)
                .withPrincipal(new BasicPrincipal(user))
                .withGroups(ImmutableSet.of("org_example", "tier_free"))
                .withExtraCredentials(credentials)
                .build();
        return testSessionBuilder()
                .setIdentity(identity)
                .setOriginalIdentity(Identity.from(identity).withExtraCredentials(ImmutableMap.of()).build())
                .build();
    }

    @Test
    public void testTaskSessionRepresentationOmitsPreparedStatements()
    {
        Session session = Session.builder(testSessionBuilder().build())
                .setCatalog("test_catalog")
                .setSchema("test_schema")
                .setSystemProperty(QUERY_MAX_MEMORY, "1GB")
                .setCatalogSessionProperty("some_catalog", "first_property", "some_value")
                .setCatalogSessionProperty("some_catalog", "second_property", "another_value")
                .addPreparedStatement("stmt", "SELECT 1")
                .build();

        SessionRepresentation fullRepresentation = session.toSessionRepresentation();
        SessionRepresentation taskRepresentation = session.toTaskSessionRepresentation();

        assertThat(fullRepresentation.getPreparedStatements()).isEqualTo(Map.of("stmt", "SELECT 1"));
        assertThat(taskRepresentation.getPreparedStatements()).isEmpty();
        assertThat(taskRepresentation)
                .usingRecursiveComparison()
                .ignoringFields("preparedStatements")
                .isEqualTo(fullRepresentation);
    }
}
