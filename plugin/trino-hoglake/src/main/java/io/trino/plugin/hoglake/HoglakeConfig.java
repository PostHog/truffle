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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigSecuritySensitive;
import io.airlift.configuration.DefunctConfig;
import io.airlift.units.DataSize;
import io.airlift.units.MinDataSize;
import io.trino.plugin.hoglake.rest.HoglakeCallerTokenExchange;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.airlift.units.DataSize.Unit.MEGABYTE;

@DefunctConfig("hoglake.posthog-schema.enabled")
public class HoglakeConfig
{
    // With the footer cache, a split costs a cache hit plus reader setup, so a smaller
    // target buys balance across drivers and work stealing at little cost. Hoglake row
    // groups average about 150 MiB, so a range this size holds about two of them.
    public static final DataSize DEFAULT_MAX_SPLIT_SIZE = DataSize.of(256, MEGABYTE);

    private static final Pattern DURATION = Pattern.compile("\\s*(\\d+(?:\\.\\d+)?)\\s*(ms|s|m|h|d)\\s*");

    private String uri;
    private boolean multiTenant;
    private String catalog = "hoglake";
    private Duration requestTimeout = Duration.ofMinutes(2);
    private DataSize maxSplitSize = DEFAULT_MAX_SPLIT_SIZE;
    private DataSize parquetFooterCacheMaxSize = DataSize.of(64, MEGABYTE);
    private boolean parquetPrefetchEnabled = true;
    private boolean variantPathAssemblyEnabled = true;
    private boolean variantLazyResidualEnabled = true;
    private boolean tableStatisticsEnabled = true;
    private boolean aggregationPushdownEnabled = true;
    private String authTokenUri;
    private String authClientId;
    private String authClientSecret;
    private String authAudience = "hoglake";
    private String authToken;
    private String authTokenFile;
    private String authCallerExchangeUri;
    private boolean authCallerExchangeAllowInsecureHttp;
    private int authCallerExchangeMaxConcurrent = 64;

    @NotNull
    public String getUri()
    {
        return uri;
    }

    @Config("hoglake.uri")
    @ConfigDescription("Hoglake REST base URI, without a /v1 suffix")
    public HoglakeConfig setUri(String uri)
    {
        this.uri = uri == null ? null : HoglakeClient.validateBaseUri(uri).toString();
        return this;
    }

    public boolean isMultiTenant()
    {
        return multiTenant;
    }

    @Config("hoglake.multi-tenant")
    @ConfigDescription("Enable independently verified session authority for shared metadata requests")
    public HoglakeConfig setMultiTenant(boolean multiTenant)
    {
        this.multiTenant = multiTenant;
        return this;
    }

    public String getCatalog()
    {
        return catalog;
    }

    @Config("hoglake.catalog")
    @ConfigDescription("Hoglake catalog to expose")
    public HoglakeConfig setCatalog(String catalog)
    {
        if (catalog == null || catalog.isBlank()) {
            throw new IllegalArgumentException("hoglake.catalog must not be empty");
        }
        this.catalog = catalog;
        return this;
    }

    public Duration getRequestTimeout()
    {
        return requestTimeout;
    }

    @Config("hoglake.client.request-timeout")
    @ConfigDescription("Timeout for a Hoglake REST request")
    public HoglakeConfig setRequestTimeout(String requestTimeout)
    {
        this.requestTimeout = parseDuration(requestTimeout);
        return this;
    }

    @NotNull
    @MinDataSize("1MB")
    public DataSize getMaxSplitSize()
    {
        return maxSplitSize;
    }

    @Config("hoglake.max-split-size")
    @ConfigDescription("Largest byte range of one Parquet file assigned to a single split")
    public HoglakeConfig setMaxSplitSize(DataSize maxSplitSize)
    {
        this.maxSplitSize = maxSplitSize;
        return this;
    }

    @NotNull
    public DataSize getParquetFooterCacheMaxSize()
    {
        return parquetFooterCacheMaxSize;
    }

    @Config("hoglake.parquet-footer-cache.max-size")
    @ConfigDescription("Maximum serialized size of the parsed Parquet footers each worker caches; 0B disables the cache")
    public HoglakeConfig setParquetFooterCacheMaxSize(DataSize parquetFooterCacheMaxSize)
    {
        this.parquetFooterCacheMaxSize = parquetFooterCacheMaxSize;
        return this;
    }

    public boolean isParquetPrefetchEnabled()
    {
        return parquetPrefetchEnabled;
    }

    @Config("hoglake.parquet-prefetch-enabled")
    @ConfigDescription("Read upcoming ranges of Parquet files in S3 in the background, in parallel, while a split is processed")
    public HoglakeConfig setParquetPrefetchEnabled(boolean parquetPrefetchEnabled)
    {
        this.parquetPrefetchEnabled = parquetPrefetchEnabled;
        return this;
    }

    public boolean isVariantPathAssemblyEnabled()
    {
        return variantPathAssemblyEnabled;
    }

    @Config("hoglake.variant-path-assembly-enabled")
    @ConfigDescription("Build pushed-down VARIANT subscripts from the parts of each value that they read, instead of from the whole value")
    public HoglakeConfig setVariantPathAssemblyEnabled(boolean variantPathAssemblyEnabled)
    {
        this.variantPathAssemblyEnabled = variantPathAssemblyEnabled;
        return this;
    }

    public boolean isVariantLazyResidualEnabled()
    {
        return variantLazyResidualEnabled;
    }

    @Config("hoglake.variant-lazy-residual-enabled")
    @ConfigDescription("Read the metadata and value columns of a shredded VARIANT with pushed-down subscripts only for the batches of rows that need them")
    public HoglakeConfig setVariantLazyResidualEnabled(boolean variantLazyResidualEnabled)
    {
        this.variantLazyResidualEnabled = variantLazyResidualEnabled;
        return this;
    }

    public boolean isTableStatisticsEnabled()
    {
        return tableStatisticsEnabled;
    }

    @Config("hoglake.table-statistics-enabled")
    @ConfigDescription("Give the cost-based optimizer the row count Hoglake reports for a table at the snapshot a query reads")
    public HoglakeConfig setTableStatisticsEnabled(boolean tableStatisticsEnabled)
    {
        this.tableStatisticsEnabled = tableStatisticsEnabled;
        return this;
    }

    public boolean isAggregationPushdownEnabled()
    {
        return aggregationPushdownEnabled;
    }

    @Config("hoglake.aggregation-pushdown-enabled")
    @ConfigDescription("Answer unfiltered global COUNT, MIN, and MAX aggregates from catalog metadata when exact statistics are available")
    public HoglakeConfig setAggregationPushdownEnabled(boolean aggregationPushdownEnabled)
    {
        this.aggregationPushdownEnabled = aggregationPushdownEnabled;
        return this;
    }

    /**
     * Airlift-style duration: a positive decimal plus ms/s/m/h/d.
     */
    public Optional<String> getAuthTokenUri()
    {
        return Optional.ofNullable(authTokenUri);
    }

    @Config("hoglake.auth.token-uri")
    @ConfigDescription("OAuth2 token endpoint that mints Hoglake access tokens (client credentials grant)")
    public HoglakeConfig setAuthTokenUri(String authTokenUri)
    {
        this.authTokenUri = authTokenUri == null || authTokenUri.isBlank() ? null : validateHttpUri("hoglake.auth.token-uri", authTokenUri.trim());
        return this;
    }

    public Optional<String> getAuthClientId()
    {
        return Optional.ofNullable(authClientId);
    }

    @Config("hoglake.auth.client-id")
    @ConfigDescription("Client id for the Hoglake token endpoint")
    public HoglakeConfig setAuthClientId(String authClientId)
    {
        this.authClientId = authClientId == null || authClientId.isBlank() ? null : authClientId;
        return this;
    }

    public Optional<String> getAuthClientSecret()
    {
        return Optional.ofNullable(authClientSecret);
    }

    @Config("hoglake.auth.client-secret")
    @ConfigSecuritySensitive
    @ConfigDescription("Client secret for the Hoglake token endpoint")
    public HoglakeConfig setAuthClientSecret(String authClientSecret)
    {
        this.authClientSecret = authClientSecret == null || authClientSecret.isEmpty() ? null : authClientSecret;
        return this;
    }

    @NotNull
    public String getAuthAudience()
    {
        return authAudience;
    }

    @Config("hoglake.auth.audience")
    @ConfigDescription("Audience requested from the token endpoint or the token exchange endpoint")
    public HoglakeConfig setAuthAudience(String authAudience)
    {
        this.authAudience = authAudience;
        return this;
    }

    public Optional<String> getAuthToken()
    {
        return Optional.ofNullable(authToken);
    }

    @Config("hoglake.auth.token")
    @ConfigSecuritySensitive
    @ConfigDescription("A fixed bearer token for the Hoglake server, instead of a token endpoint")
    public HoglakeConfig setAuthToken(String authToken)
    {
        this.authToken = authToken == null || authToken.isBlank() ? null : authToken.trim();
        return this;
    }

    public Optional<String> getAuthTokenFile()
    {
        return Optional.ofNullable(authTokenFile);
    }

    @Config("hoglake.auth.token-file")
    @ConfigDescription("A file holding a bearer token for the Hoglake server, re-read when it changes, instead of a token endpoint")
    public HoglakeConfig setAuthTokenFile(String authTokenFile)
    {
        this.authTokenFile = authTokenFile == null || authTokenFile.isBlank() ? null : authTokenFile.trim();
        return this;
    }

    public Optional<String> getAuthCallerExchangeUri()
    {
        return Optional.ofNullable(authCallerExchangeUri);
    }

    @Config("hoglake.auth.caller-exchange-uri")
    @ConfigDescription("Token exchange endpoint (RFC 8693) that trades the query user's forwarded token for a Hoglake token, instead of a catalog credential")
    public HoglakeConfig setAuthCallerExchangeUri(String authCallerExchangeUri)
    {
        this.authCallerExchangeUri = authCallerExchangeUri == null || authCallerExchangeUri.isBlank() ? null : validateCallerExchangeUri(authCallerExchangeUri.trim());
        return this;
    }

    // Messages show the endpoint only as scheme://host[:port]/path: the value could carry
    // credentials in its user information or query
    private static String validateCallerExchangeUri(String value)
    {
        URI parsed;
        try {
            parsed = new URI(value);
        }
        catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid hoglake.auth.caller-exchange-uri: not a valid URI");
        }
        if ((!"http".equals(parsed.getScheme()) && !"https".equals(parsed.getScheme())) || parsed.getHost() == null) {
            throw new IllegalArgumentException("Invalid hoglake.auth.caller-exchange-uri: must be an http(s) URL with a host");
        }
        if (parsed.getRawUserInfo() != null) {
            throw new IllegalArgumentException("Invalid hoglake.auth.caller-exchange-uri '" + HoglakeCallerTokenExchange.displayUri(parsed) + "': must not contain user information");
        }
        if (parsed.getRawQuery() != null || parsed.getRawFragment() != null) {
            throw new IllegalArgumentException("Invalid hoglake.auth.caller-exchange-uri '" + HoglakeCallerTokenExchange.displayUri(parsed) + "': must not contain a query or fragment");
        }
        return parsed.toString();
    }

    public boolean isAuthCallerExchangeAllowInsecureHttp()
    {
        return authCallerExchangeAllowInsecureHttp;
    }

    @Config("hoglake.auth.caller-exchange-allow-insecure-http")
    @ConfigDescription("In caller-exchange mode, allow an http hoglake.auth.caller-exchange-uri or hoglake.uri beyond a loopback host, which sends callers' bearer tokens or their exchanged Hoglake tokens in cleartext; only for endpoints on a trusted, encrypted network")
    public HoglakeConfig setAuthCallerExchangeAllowInsecureHttp(boolean authCallerExchangeAllowInsecureHttp)
    {
        this.authCallerExchangeAllowInsecureHttp = authCallerExchangeAllowInsecureHttp;
        return this;
    }

    @Min(1)
    public int getAuthCallerExchangeMaxConcurrent()
    {
        return authCallerExchangeMaxConcurrent;
    }

    @Config("hoglake.auth.caller-exchange-max-concurrent")
    @ConfigDescription("In caller-exchange mode, the most token exchanges this catalog runs at once; a request that cannot start one within the exchange timeout fails")
    public HoglakeConfig setAuthCallerExchangeMaxConcurrent(int authCallerExchangeMaxConcurrent)
    {
        this.authCallerExchangeMaxConcurrent = authCallerExchangeMaxConcurrent;
        return this;
    }

    // In caller-exchange mode both URIs carry a bearer of the caller: the exchange
    // gets the caller's own login token and hoglake.uri gets the Hoglake token
    // exchanged for it. By default neither is sent in cleartext beyond this host.
    @AssertTrue(message = "hoglake.auth.caller-exchange-allow-insecure-http=true requires hoglake.auth.caller-exchange-uri and an http hoglake.auth.caller-exchange-uri or hoglake.uri beyond a loopback host")
    public boolean isCallerExchangeInsecureHttpNeeded()
    {
        if (!authCallerExchangeAllowInsecureHttp) {
            return true;
        }
        return authCallerExchangeUri != null && (isCleartextBeyondLoopback(authCallerExchangeUri) || (uri != null && isCleartextBeyondLoopback(uri)));
    }

    @AssertTrue(message = "In caller-exchange mode, hoglake.auth.caller-exchange-uri and hoglake.uri must be https URLs, or http only to a loopback host, unless hoglake.auth.caller-exchange-allow-insecure-http=true")
    public boolean isCallerExchangeTransportAllowed()
    {
        if (authCallerExchangeUri == null || authCallerExchangeAllowInsecureHttp) {
            return true;
        }
        return !isCleartextBeyondLoopback(authCallerExchangeUri) && (uri == null || !isCleartextBeyondLoopback(uri));
    }

    // hoglake.uri carries the caller's exchanged token in this mode, so it must not
    // carry credentials of its own in the URI either
    @AssertTrue(message = "In caller-exchange mode, hoglake.uri must not contain user information")
    public boolean isCallerExchangeHoglakeUriWithoutUserInfo()
    {
        return authCallerExchangeUri == null || uri == null || URI.create(uri).getRawUserInfo() == null;
    }

    private static boolean isCleartextBeyondLoopback(String value)
    {
        URI parsed = URI.create(value);
        return "http".equals(parsed.getScheme()) && !isLoopback(parsed.getHost());
    }

    private static boolean isLoopback(String host)
    {
        String bare = host.startsWith("[") && host.endsWith("]") ? host.substring(1, host.length() - 1) : host;
        if (bare.equalsIgnoreCase("localhost")) {
            return true;
        }
        try {
            return InetAddress.ofLiteral(bare).isLoopbackAddress();
        }
        catch (IllegalArgumentException _) {
            // A host name: only localhost is known to be loopback
            return false;
        }
    }

    // All three or none: a catalog with a token endpoint and no secret would
    // otherwise register fine and then fail every query.
    @AssertTrue(message = "hoglake.auth.token-uri, hoglake.auth.client-id and hoglake.auth.client-secret must be set together")
    public boolean isAuthConfigComplete()
    {
        int set = (authTokenUri == null ? 0 : 1) + (authClientId == null ? 0 : 1) + (authClientSecret == null ? 0 : 1);
        return set == 0 || set == 3;
    }

    /**
     * The ways this catalog can get a token, of which at most one may be
     * configured. Checked where the source is built rather than as a bean
     * constraint, so the full-mapping config test can still set every property.
     */
    public int configuredAuthSources()
    {
        return (authTokenUri == null && authClientId == null && authClientSecret == null ? 0 : 1)
                + (authToken == null ? 0 : 1)
                + (authTokenFile == null ? 0 : 1)
                + (authCallerExchangeUri == null ? 0 : 1);
    }

    private static String validateHttpUri(String property, String value)
    {
        URI parsed;
        try {
            parsed = new URI(value);
        }
        catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid " + property + " '" + value + "': " + e.getMessage(), e);
        }
        if ((!"http".equals(parsed.getScheme()) && !"https".equals(parsed.getScheme())) || parsed.getHost() == null) {
            throw new IllegalArgumentException("Invalid " + property + " '" + value + "': must be an http(s) URL with a host");
        }
        return parsed.toString();
    }

    private static Duration parseDuration(String value)
    {
        Matcher matcher = DURATION.matcher(value);
        if (!matcher.matches()) {
            throw new IllegalArgumentException(
                    "Invalid hoglake.client.request-timeout '" + value + "' (expected e.g. 500ms, 30s, 2m, 1h)");
        }
        double amount = Double.parseDouble(matcher.group(1));
        double millisPerUnit = switch (matcher.group(2)) {
            case "ms" -> 1;
            case "s" -> 1_000;
            case "m" -> 60_000;
            case "h" -> 3_600_000;
            case "d" -> 86_400_000;
            default -> throw new IllegalStateException("unreachable");
        };
        long millis = Math.round(amount * millisPerUnit);
        if (millis <= 0) {
            throw new IllegalArgumentException(
                    "Invalid hoglake.client.request-timeout '" + value + "': must be positive");
        }
        return Duration.ofMillis(millis);
    }
}
