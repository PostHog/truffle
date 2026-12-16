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
package io.trino.server.security.jwt;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.LegacyConfig;
import io.airlift.configuration.validation.FileExists;
import io.airlift.units.Duration;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.NotNull;

import java.io.File;
import java.util.Optional;

import static java.util.concurrent.TimeUnit.SECONDS;

public class JwtAuthenticatorConfig
{
    private String keyFile;
    private String requiredIssuer;
    private String requiredAudience;
    private String principalField = "sub";
    private Optional<String> userMappingPattern = Optional.empty();
    private Optional<File> userMappingFile = Optional.empty();
    private Optional<String> groupsField = Optional.empty();
    private Optional<String> allowedGroupPattern = Optional.empty();
    private Optional<String> requiredTenantKind = Optional.empty();
    private boolean callerTokenExchangeEnabled;
    private boolean forwardToken;
    private Duration minRemainingLifetime = new Duration(0, SECONDS);

    @NotNull
    public String getKeyFile()
    {
        return keyFile;
    }

    @Config("http-server.authentication.jwt.key-file")
    @LegacyConfig("http.authentication.jwt.key-file")
    public JwtAuthenticatorConfig setKeyFile(String keyFile)
    {
        this.keyFile = keyFile;
        return this;
    }

    public String getRequiredIssuer()
    {
        return requiredIssuer;
    }

    @Config("http-server.authentication.jwt.required-issuer")
    @LegacyConfig("http.authentication.jwt.required-issuer")
    public JwtAuthenticatorConfig setRequiredIssuer(String requiredIssuer)
    {
        this.requiredIssuer = requiredIssuer;
        return this;
    }

    public String getRequiredAudience()
    {
        return requiredAudience;
    }

    @Config("http-server.authentication.jwt.required-audience")
    @LegacyConfig("http.authentication.jwt.required-audience")
    public JwtAuthenticatorConfig setRequiredAudience(String requiredAudience)
    {
        this.requiredAudience = requiredAudience;
        return this;
    }

    @NotNull
    public String getPrincipalField()
    {
        return principalField;
    }

    @Config("http-server.authentication.jwt.principal-field")
    public JwtAuthenticatorConfig setPrincipalField(String principalField)
    {
        this.principalField = principalField;
        return this;
    }

    public Optional<String> getUserMappingPattern()
    {
        return userMappingPattern;
    }

    @Config("http-server.authentication.jwt.user-mapping.pattern")
    public JwtAuthenticatorConfig setUserMappingPattern(String userMappingPattern)
    {
        this.userMappingPattern = Optional.ofNullable(userMappingPattern);
        return this;
    }

    public Optional<@FileExists File> getUserMappingFile()
    {
        return userMappingFile;
    }

    @Config("http-server.authentication.jwt.user-mapping.file")
    public JwtAuthenticatorConfig setUserMappingFile(File userMappingFile)
    {
        this.userMappingFile = Optional.ofNullable(userMappingFile);
        return this;
    }

    public boolean isForwardToken()
    {
        return forwardToken;
    }

    @Config("http-server.authentication.jwt.forward-token")
    @ConfigDescription("Attach the caller's verified JWT to the session identity, for connectors that act as the caller")
    public JwtAuthenticatorConfig setForwardToken(boolean forwardToken)
    {
        this.forwardToken = forwardToken;
        return this;
    }

    @MinDuration("0s")
    @NotNull
    public Duration getMinRemainingLifetime()
    {
        return minRemainingLifetime;
    }

    @Config("http-server.authentication.jwt.min-remaining-lifetime")
    @ConfigDescription("Refuse a JWT that expires within this time; 0s disables the check")
    public JwtAuthenticatorConfig setMinRemainingLifetime(Duration minRemainingLifetime)
    {
        this.minRemainingLifetime = minRemainingLifetime;
        return this;
    }

    public Optional<String> getGroupsField()
    {
        return groupsField;
    }

    @Config("http-server.authentication.jwt.groups-field")
    @ConfigDescription("JWT claim containing an array of group names to attach to the authenticated identity")
    public JwtAuthenticatorConfig setGroupsField(String groupsField)
    {
        this.groupsField = Optional.ofNullable(groupsField);
        return this;
    }

    public Optional<String> getAllowedGroupPattern()
    {
        return allowedGroupPattern;
    }

    @Config("http-server.authentication.jwt.allowed-group-pattern")
    @ConfigDescription("Regular expression that every group extracted from groups-field must match")
    public JwtAuthenticatorConfig setAllowedGroupPattern(String allowedGroupPattern)
    {
        this.allowedGroupPattern = Optional.ofNullable(allowedGroupPattern);
        return this;
    }

    public Optional<String> getRequiredTenantKind()
    {
        return requiredTenantKind;
    }

    @Config("http-server.authentication.jwt.required-tenant-kind")
    @ConfigDescription("Required value of the ten claim in the JWT")
    public JwtAuthenticatorConfig setRequiredTenantKind(String requiredTenantKind)
    {
        this.requiredTenantKind = Optional.ofNullable(requiredTenantKind);
        return this;
    }

    public boolean isCallerTokenExchangeEnabled()
    {
        return callerTokenExchangeEnabled;
    }

    @Config("http-server.authentication.jwt.caller-token-exchange.enabled")
    @ConfigDescription("Exchange verified Hoglake user JWTs for a Hoglake session JWT via the caller token client")
    public JwtAuthenticatorConfig setCallerTokenExchangeEnabled(boolean callerTokenExchangeEnabled)
    {
        this.callerTokenExchangeEnabled = callerTokenExchangeEnabled;
        return this;
    }
}
