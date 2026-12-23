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
import io.airlift.configuration.ConfigurationFactory;
import io.airlift.units.DataSize;
import io.trino.plugin.hoglake.rest.HoglakeTokenSource;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestHoglakeConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(HoglakeConfig.class)
                .setUri(null)
                .setMultiTenant(false)
                .setCatalog("hoglake")
                .setRequestTimeout("2m")
                .setMaxSplitSize(DataSize.of(256, MEGABYTE))
                .setParquetFooterCacheMaxSize(DataSize.of(64, MEGABYTE))
                .setParquetPrefetchEnabled(true)
                .setVariantPathAssemblyEnabled(true)
                .setVariantLazyResidualEnabled(true)
                .setTableStatisticsEnabled(true)
                .setAggregationPushdownEnabled(true)
                .setAuthTokenUri(null)
                .setAuthClientId(null)
                .setAuthClientSecret(null)
                .setAuthAudience("hoglake")
                .setAuthToken(null)
                .setAuthTokenFile(null)
                .setAuthCallerExchangeUri(null)
                .setAuthCallerExchangeAllowInsecureHttp(false)
                .setAuthCallerExchangeMaxConcurrent(64));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        assertFullMapping(ImmutableMap.<String, String>builder()
                        .put("hoglake.uri", "http://localhost:8080")
                        .put("hoglake.multi-tenant", "true")
                        .put("hoglake.catalog", "lake")
                        .put("hoglake.client.request-timeout", "45s")
                        .put("hoglake.max-split-size", "1GB")
                        .put("hoglake.parquet-footer-cache.max-size", "16MB")
                        .put("hoglake.parquet-prefetch-enabled", "false")
                        .put("hoglake.variant-path-assembly-enabled", "false")
                        .put("hoglake.variant-lazy-residual-enabled", "false")
                        .put("hoglake.table-statistics-enabled", "false")
                        .put("hoglake.aggregation-pushdown-enabled", "false")
                        .put("hoglake.auth.token-uri", "https://hogtower:8443/oauth/token")
                        .put("hoglake.auth.client-id", "hlc_0123")
                        .put("hoglake.auth.client-secret", "s3cret")
                        .put("hoglake.auth.audience", "hoglake-dev")
                        .put("hoglake.auth.token", "eyJhbGciOiJFUzI1NiJ9.e30.sig")
                        .put("hoglake.auth.token-file", "/etc/trino/hoglake.token")
                        .put("hoglake.auth.caller-exchange-uri", "http://hogtower.hogtower.svc.cluster.local:8083/internal/gigahog/trino-token")
                        .put("hoglake.auth.caller-exchange-allow-insecure-http", "true")
                        .put("hoglake.auth.caller-exchange-max-concurrent", "8")
                        .buildOrThrow(),
                new HoglakeConfig()
                        .setUri("http://localhost:8080")
                        .setMultiTenant(true)
                        .setCatalog("lake")
                        .setRequestTimeout("45s")
                        .setMaxSplitSize(DataSize.of(1, GIGABYTE))
                        .setParquetFooterCacheMaxSize(DataSize.of(16, MEGABYTE))
                        .setParquetPrefetchEnabled(false)
                        .setVariantPathAssemblyEnabled(false)
                        .setVariantLazyResidualEnabled(false)
                        .setTableStatisticsEnabled(false)
                        .setAggregationPushdownEnabled(false)
                        .setAuthTokenUri("https://hogtower:8443/oauth/token")
                        .setAuthClientId("hlc_0123")
                        .setAuthClientSecret("s3cret")
                        .setAuthAudience("hoglake-dev")
                        .setAuthToken("eyJhbGciOiJFUzI1NiJ9.e30.sig")
                        .setAuthTokenFile("/etc/trino/hoglake.token")
                        .setAuthCallerExchangeUri("http://hogtower.hogtower.svc.cluster.local:8083/internal/gigahog/trino-token")
                        .setAuthCallerExchangeAllowInsecureHttp(true)
                        .setAuthCallerExchangeMaxConcurrent(8));
    }

    @Test
    void callerExchangeMaxConcurrentIsAtLeastOne()
    {
        for (String value : List.of("0", "-1")) {
            assertThatThrownBy(() -> parse(Map.of(
                    "hoglake.uri", "http://h:1",
                    "hoglake.auth.caller-exchange-max-concurrent", value)))
                    .isInstanceOf(RuntimeException.class)
                    .hasStackTraceContaining("authCallerExchangeMaxConcurrent")
                    .hasStackTraceContaining("must be greater than or equal to 1");
        }
        assertThat(parse(Map.of(
                "hoglake.uri", "http://h:1",
                "hoglake.auth.caller-exchange-max-concurrent", "1")).getAuthCallerExchangeMaxConcurrent()).isEqualTo(1);
    }

    @Test
    void removedSchemaPropertyIsDefunct()
    {
        for (String value : List.of("true", "false")) {
            assertThatThrownBy(() -> parse(Map.of(
                    "hoglake.uri", "http://h:1",
                    "hoglake.posthog-schema.enabled", value)))
                    .isInstanceOf(RuntimeException.class)
                    .hasStackTraceContaining("Defunct property 'hoglake.posthog-schema.enabled'")
                    .hasStackTraceContaining("cannot be configured");
        }
    }

    @Test
    void authPropertiesMustBeSetTogether()
    {
        assertThatThrownBy(() -> parse(Map.of(
                "hoglake.uri", "http://h:1",
                "hoglake.auth.token-uri", "https://hogtower:8443/oauth/token")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("must be set together");
        assertThat(parse(Map.of(
                "hoglake.uri", "http://h:1",
                "hoglake.auth.token-uri", "https://hogtower:8443/oauth/token",
                "hoglake.auth.client-id", "hlc_0123",
                "hoglake.auth.client-secret", "s3cret")).getAuthClientId()).contains("hlc_0123");
    }

    @Test
    void authSourcesAreMutuallyExclusive()
    {
        HoglakeConfig endpointAndToken = parse(Map.of(
                "hoglake.uri", "http://h:1",
                "hoglake.auth.token-uri", "https://hogtower:8443/oauth/token",
                "hoglake.auth.client-id", "hlc_0123",
                "hoglake.auth.client-secret", "s3cret",
                "hoglake.auth.token", "t1"));
        assertThat(endpointAndToken.configuredAuthSources()).isEqualTo(2);
        assertThatThrownBy(() -> HoglakeModule.createTokenSource(endpointAndToken))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("mutually exclusive");
        assertThatThrownBy(() -> HoglakeModule.createTokenSource(parse(Map.of(
                "hoglake.uri", "http://h:1",
                "hoglake.auth.token", "t1",
                "hoglake.auth.token-file", "/tmp/t"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("mutually exclusive");
        // Each on its own is fine, and none is the unauthenticated source.
        assertThat(HoglakeModule.createTokenSource(parse(Map.of("hoglake.uri", "http://h:1", "hoglake.auth.token", "t1"))))
                .isInstanceOf(HoglakeTokenSource.Fixed.class);
        assertThat(HoglakeModule.createTokenSource(parse(Map.of("hoglake.uri", "http://h:1", "hoglake.auth.token-file", "/tmp/t"))))
                .isInstanceOf(HoglakeTokenSource.TokenFile.class);
        assertThat(HoglakeModule.createTokenSource(parse(Map.of("hoglake.uri", "http://h:1"))))
                .isSameAs(HoglakeTokenSource.NONE);
    }

    @Test
    void callerExchangeIsExclusiveWithEveryOtherAuthSource()
    {
        String exchangeUri = "https://issuer.example/oauth/token-exchange";
        for (Map<String, String> other : List.of(
                Map.of("hoglake.auth.token", "t1"),
                Map.of("hoglake.auth.token-file", "/tmp/t"),
                Map.of(
                        "hoglake.auth.token-uri", "https://issuer.example/oauth/token",
                        "hoglake.auth.client-id", "hlc_0123",
                        "hoglake.auth.client-secret", "s3cret"))) {
            HoglakeConfig config = parse(ImmutableMap.<String, String>builder()
                    .put("hoglake.uri", "https://h:1")
                    .put("hoglake.auth.caller-exchange-uri", exchangeUri)
                    .putAll(other)
                    .buildOrThrow());
            assertThat(config.configuredAuthSources()).isEqualTo(2);
            assertThatThrownBy(() -> HoglakeModule.createTokenSource(config))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("mutually exclusive")
                    .hasMessageContaining("hoglake.auth.caller-exchange-uri");
        }

        // On its own: no catalog credential, and an exchange for each session's caller
        HoglakeConfig config = parse(Map.of(
                "hoglake.uri", "https://h:1",
                "hoglake.auth.caller-exchange-uri", exchangeUri,
                "hoglake.auth.audience", "hoglake-test"));
        assertThat(config.configuredAuthSources()).isEqualTo(1);
        assertThat(HoglakeModule.createTokenSource(config)).isInstanceOf(HoglakeTokenSource.Refusing.class);
        assertThat(HoglakeModule.createCallerTokenExchange(config)).isPresent();
        assertThat(HoglakeModule.createCallerTokenExchange(parse(Map.of("hoglake.uri", "http://h:1", "hoglake.auth.token", "t1")))).isEmpty();

        assertThatThrownBy(() -> parse(Map.of("hoglake.uri", "https://h:1", "hoglake.auth.caller-exchange-uri", "file:///tmp/exchange")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("Invalid hoglake.auth.caller-exchange-uri");
    }

    @Test
    void callerExchangeUriCarriesNoUserInformation()
    {
        assertThatThrownBy(() -> parse(Map.of("hoglake.uri", "https://h:1", "hoglake.auth.caller-exchange-uri", "https://user:s3cret@issuer.example:8443/oauth/exchange?key=k3y")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("'https://issuer.example:8443/oauth/exchange': must not contain user information")
                .satisfies(failure -> assertThat(stackTrace(failure)).doesNotContain("s3cret").doesNotContain("k3y"));
        assertThatThrownBy(() -> parse(Map.of("hoglake.uri", "https://h:1", "hoglake.auth.caller-exchange-uri", "ftp://user:s3cret@issuer.example/x")))
                .satisfies(failure -> assertThat(stackTrace(failure)).contains("must be an http(s) URL with a host").doesNotContain("s3cret"));
    }

    @Test
    void callerExchangeUriHasNoQueryOrFragment()
    {
        for (String uri : List.of(
                "https://issuer.example/oauth/exchange?key=s3cret",
                "https://issuer.example/oauth/exchange#s3cret",
                "https://issuer.example/oauth/exchange?")) {
            assertThatThrownBy(() -> parse(Map.of("hoglake.uri", "https://h:1", "hoglake.auth.caller-exchange-uri", uri)))
                    .isInstanceOf(RuntimeException.class)
                    .hasStackTraceContaining("'https://issuer.example/oauth/exchange': must not contain a query or fragment")
                    .satisfies(failure -> assertThat(stackTrace(failure)).doesNotContain("s3cret"));
        }
    }

    @Test
    void insecureHttpOptInNeedsAnHttpExchangeUri()
    {
        for (Map<String, String> properties : List.of(
                Map.of("hoglake.uri", "http://h:1", "hoglake.auth.caller-exchange-allow-insecure-http", "true"),
                Map.of("hoglake.uri", "https://h:1", "hoglake.auth.caller-exchange-uri", "https://issuer.example/oauth/exchange", "hoglake.auth.caller-exchange-allow-insecure-http", "true"))) {
            assertThatThrownBy(() -> parse(properties))
                    .isInstanceOf(RuntimeException.class)
                    .hasStackTraceContaining("hoglake.auth.caller-exchange-allow-insecure-http=true requires hoglake.auth.caller-exchange-uri and an http");
        }
    }

    @Test
    void callerExchangeRequiresHttpsHoglakeUriBeyondLoopback()
    {
        // In caller-exchange mode hoglake.uri carries the caller's exchanged token
        String exchange = "https://issuer.example/oauth/exchange";
        for (String hoglake : List.of("http://gigahog-server.gigahog.svc.cluster.local:8080", "http://10.0.0.1:8080")) {
            assertThatThrownBy(() -> parse(Map.of("hoglake.uri", hoglake, "hoglake.auth.caller-exchange-uri", exchange)))
                    .isInstanceOf(RuntimeException.class)
                    .hasStackTraceContaining("hoglake.auth.caller-exchange-uri and hoglake.uri must be https URLs, or http only to a loopback host");
            assertThat(parse(Map.of(
                    "hoglake.uri", hoglake,
                    "hoglake.auth.caller-exchange-uri", exchange,
                    "hoglake.auth.caller-exchange-allow-insecure-http", "true")).getUri()).isEqualTo(hoglake);
        }
        for (String hoglake : List.of("https://hoglake.example", "http://localhost:8080", "http://127.0.0.1:8080", "http://[::1]:8080")) {
            assertThat(parse(Map.of("hoglake.uri", hoglake, "hoglake.auth.caller-exchange-uri", exchange)).getUri()).isEqualTo(hoglake);
        }
        // Outside caller-exchange mode, hoglake.uri keeps accepting http
        assertThat(parse(Map.of("hoglake.uri", "http://h:1")).getUri()).isEqualTo("http://h:1");
    }

    @Test
    void callerExchangeHoglakeUriCarriesNoUserInformation()
    {
        assertThatThrownBy(() -> parse(Map.of("hoglake.uri", "https://user:s3cret@hoglake.example", "hoglake.auth.caller-exchange-uri", "https://issuer.example/oauth/exchange")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("hoglake.uri must not contain user information");
    }

    private static String stackTrace(Throwable failure)
    {
        StringWriter writer = new StringWriter();
        failure.printStackTrace(new PrintWriter(writer));
        return writer.toString();
    }

    @Test
    void callerExchangeRequiresHttpsBeyondLoopback()
    {
        // The exchange carries the caller's own bearer token
        for (String uri : List.of(
                "http://issuer.example/oauth/token-exchange",
                "http://10.0.0.1:8083/internal/gigahog/trino-token",
                "http://hogtower.hogtower.svc.cluster.local:8083/internal/gigahog/trino-token",
                "http://127.example/oauth/token-exchange")) {
            assertThatThrownBy(() -> parse(Map.of("hoglake.uri", "https://h:1", "hoglake.auth.caller-exchange-uri", uri)))
                    .isInstanceOf(RuntimeException.class)
                    .hasStackTraceContaining("must be https URLs, or http only to a loopback host");
            // Only with the explicit opt-in, for an endpoint on a trusted, encrypted network
            assertThat(parse(Map.of(
                    "hoglake.uri", "https://h:1",
                    "hoglake.auth.caller-exchange-uri", uri,
                    "hoglake.auth.caller-exchange-allow-insecure-http", "true")).getAuthCallerExchangeUri()).contains(uri);
        }
        for (String uri : List.of(
                "https://issuer.example/oauth/token-exchange",
                "http://localhost:8083/oauth/token-exchange",
                "http://127.0.0.1:8083/oauth/token-exchange",
                "http://127.1.2.3/oauth/token-exchange",
                "http://[::1]:8083/oauth/token-exchange")) {
            assertThat(parse(Map.of("hoglake.uri", "https://h:1", "hoglake.auth.caller-exchange-uri", uri)).getAuthCallerExchangeUri()).contains(uri);
        }
    }

    @Test
    void maxSplitSizeBelowOneMegabyteIsRejected()
    {
        assertThatThrownBy(() -> parse(Map.of(
                "hoglake.uri", "http://h:1",
                "hoglake.max-split-size", "512kB")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("maxSplitSize");
        assertThat(parse(Map.of("hoglake.uri", "http://h:1", "hoglake.max-split-size", "1MB")).getMaxSplitSize())
                .isEqualTo(DataSize.of(1, MEGABYTE));
    }

    @Test
    void parquetFooterCacheCanBeDisabled()
    {
        assertThat(parse(Map.of("hoglake.uri", "http://h:1", "hoglake.parquet-footer-cache.max-size", "0B")).getParquetFooterCacheMaxSize())
                .isEqualTo(DataSize.ofBytes(0));
    }

    @Test
    void parsesFullConfig()
    {
        HoglakeConfig config = parse(Map.of(
                "hoglake.uri", "http://hoglake:8080/",
                "hoglake.catalog", "lake",
                "hoglake.client.request-timeout", "45s"));
        assertThat(config.getUri()).isEqualTo("http://hoglake:8080"); // trailing slash trimmed
        assertThat(config.getCatalog()).isEqualTo("lake");
        assertThat(config.getRequestTimeout()).isEqualTo(Duration.ofSeconds(45));
    }

    @Test
    void appliesDefaults()
    {
        HoglakeConfig config = parse(Map.of("hoglake.uri", "http://h:1"));
        assertThat(config.getCatalog()).isEqualTo("hoglake");
        assertThat(config.getRequestTimeout()).isEqualTo(Duration.ofMinutes(2));
    }

    @Test
    void requiresUri()
    {
        assertThatThrownBy(() -> parse(Map.of("hoglake.catalog", "lake")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("uri");
    }

    @Test
    void allTrailingSlashesAreCollapsed()
    {
        // Regression: single-trim used to leave "http://h:8080//" with
        // one trailing slash, producing "...//v1/..." request paths.
        assertThat(parse(Map.of("hoglake.uri", "http://h:8080//")).getUri())
                .isEqualTo("http://h:8080");
        assertThat(parse(Map.of("hoglake.uri", "http://h:8080///")).getUri())
                .isEqualTo("http://h:8080");
    }

    @Test
    void emptyCatalogValueIsRejectedAtLoadTime()
    {
        // Regression: `hoglake.catalog=` (present but empty) used to be
        // kept as "", producing /v1/catalogs//namespaces requests. An
        // explicit empty value is a typo — reject at load, not per query.
        assertThatThrownBy(() -> parse(Map.of(
                "hoglake.uri", "http://h:1",
                "hoglake.catalog", "")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("hoglake.catalog");
    }

    @Test
    void malformedUriIsRejectedAtLoadTime()
    {
        // Regression: a bad port or missing scheme used to be accepted
        // here and fail every query at request-build time instead.
        assertThatThrownBy(() -> parse(Map.of("hoglake.uri", "http://h:notaport")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("uri");
        assertThatThrownBy(() -> parse(Map.of("hoglake.uri", "not a uri at all")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("uri");
        assertThatThrownBy(() -> parse(Map.of("hoglake.uri", "ftp://h:1")))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("scheme");
    }

    @Test
    void requestTimeoutParsesAirliftStyleDurations()
    {
        assertThat(timeout("500ms")).isEqualTo(Duration.ofMillis(500));
        assertThat(timeout("30s")).isEqualTo(Duration.ofSeconds(30));
        assertThat(timeout("2m")).isEqualTo(Duration.ofMinutes(2));
        assertThat(timeout("1h")).isEqualTo(Duration.ofHours(1));
        assertThat(timeout("1.5s")).isEqualTo(Duration.ofMillis(1500));
    }

    @Test
    void malformedRequestTimeoutIsRejectedAtLoadTime()
    {
        assertThatThrownBy(() -> timeout("30"))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("hoglake.client.request-timeout");
        assertThatThrownBy(() -> timeout("fast"))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("hoglake.client.request-timeout");
        assertThatThrownBy(() -> timeout("0s"))
                .isInstanceOf(RuntimeException.class)
                .hasStackTraceContaining("positive");
    }

    private static Duration timeout(String value)
    {
        return parse(Map.of(
                "hoglake.uri", "http://h:1",
                "hoglake.client.request-timeout", value)).getRequestTimeout();
    }

    private static HoglakeConfig parse(Map<String, String> properties)
    {
        return new ConfigurationFactory(properties).build(HoglakeConfig.class);
    }
}
