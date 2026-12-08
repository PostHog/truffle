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
package io.trino.server.security;

import com.google.common.collect.ImmutableList;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import jakarta.validation.constraints.NotNull;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Locale.ENGLISH;

/**
 * Which catalogs receive the bearer token a caller authenticated with, when an
 * authenticator forwards it ({@code http-server.authentication.oauth2.forward-access-token},
 * {@code http-server.authentication.jwt.forward-token}). Every other catalog's connector
 * session holds no trace of it.
 */
public class CallerTokenForwardingConfig
{
    private List<String> catalogs = ImmutableList.of();

    @NotNull
    public List<String> getCatalogs()
    {
        return catalogs;
    }

    @Config("http-server.authentication.forward-token.catalogs")
    @ConfigDescription("Catalogs whose connector sessions receive a forwarded caller token; none by default")
    public CallerTokenForwardingConfig setCatalogs(List<String> catalogs)
    {
        ImmutableList.Builder<String> names = ImmutableList.builder();
        for (String catalog : catalogs) {
            String name = catalog.trim().toLowerCase(ENGLISH);
            checkArgument(!name.isEmpty(), "Empty catalog name in http-server.authentication.forward-token.catalogs");
            names.add(name);
        }
        this.catalogs = names.build().stream().distinct().collect(toImmutableList());
        return this;
    }
}
