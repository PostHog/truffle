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

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static org.assertj.core.api.Assertions.assertThat;

public class TestCallerTokenForwardingConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(CallerTokenForwardingConfig.class)
                .setCatalogs(List.of()));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.of("http-server.authentication.forward-token.catalogs", "lake,gigahog");
        CallerTokenForwardingConfig expected = new CallerTokenForwardingConfig()
                .setCatalogs(List.of("lake", "gigahog"));
        assertFullMapping(properties, expected);
    }

    @Test
    public void testCatalogNamesAreNormalized()
    {
        assertThat(new CallerTokenForwardingConfig().setCatalogs(List.of(" Lake ", "lake", "GIGAHOG")).getCatalogs())
                .containsExactly("lake", "gigahog");
    }
}
