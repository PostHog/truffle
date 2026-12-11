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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.CatalogSchemaName;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn;
import io.trino.spi.type.TypeId;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static java.util.Objects.requireNonNull;

/**
 * Encodes and decodes Trino view definitions stored in Hoglake under the {@code "trino"} dialect.
 *
 * <p>Every view is strictly {@code SECURITY INVOKER} with no stored owner, so view execution
 * always runs with the querying user's own session credentials and permissions.
 */
final class HoglakeViews
{
    static final String DIALECT = "trino";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private HoglakeViews() {}

    static void validateCreate(ConnectorViewDefinition definition, Map<String, Object> viewProperties)
    {
        requireNonNull(definition, "definition is null");
        if (viewProperties != null && !viewProperties.isEmpty()) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake view properties are not supported");
        }
        if (!definition.isRunAsInvoker()) {
            throw new TrinoException(NOT_SUPPORTED, "Hoglake views require SECURITY INVOKER");
        }
    }

    static String encode(ConnectorViewDefinition definition)
    {
        validateCreate(definition, Map.of());
        StoredViewDefinition stored = new StoredViewDefinition(
                definition.getOriginalSql(),
                definition.getCatalog().orElse(null),
                definition.getSchema().orElse(null),
                definition.getColumns().stream()
                        .map(column -> new StoredViewColumn(
                                column.getName(),
                                column.getType().getId(),
                                column.getComment().orElse(null)))
                        .toList(),
                definition.getComment().orElse(null),
                definition.getPath().stream()
                        .map(entry -> new StoredPathEntry(entry.getCatalogName(), entry.getSchemaName()))
                        .toList());
        try {
            return MAPPER.writeValueAsString(stored);
        }
        catch (JsonProcessingException e) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Failed to encode Hoglake view definition", e);
        }
    }

    static Optional<ConnectorViewDefinition> decode(HoglakeDtos.View view)
    {
        if (view == null || view.sql() == null || !DIALECT.equalsIgnoreCase(view.dialect())) {
            return Optional.empty();
        }
        StoredViewDefinition stored;
        try {
            stored = MAPPER.readValue(view.sql(), StoredViewDefinition.class);
        }
        catch (IOException e) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Failed to decode Hoglake view definition: " + view.name(), e);
        }
        if (stored == null || stored.originalSql() == null || stored.columns() == null || stored.columns().isEmpty()) {
            throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid Hoglake view definition: " + view.name());
        }
        List<ViewColumn> columns = stored.columns().stream()
                .map(column -> new ViewColumn(
                        column.name(),
                        TypeId.of(column.type()),
                        Optional.ofNullable(column.comment())))
                .toList();
        List<CatalogSchemaName> path = stored.path() == null
                ? List.of()
                : stored.path().stream()
                  .map(entry -> new CatalogSchemaName(entry.catalogName(), entry.schemaName()))
                  .toList();
        return Optional.of(new ConnectorViewDefinition(
                stored.originalSql(),
                Optional.ofNullable(stored.catalog()),
                Optional.ofNullable(stored.schema()),
                columns,
                Optional.ofNullable(stored.comment()),
                Optional.empty(),
                true,
                path));
    }

    static ConnectorViewDefinition withComment(ConnectorViewDefinition definition, Optional<String> comment)
    {
        return new ConnectorViewDefinition(
                definition.getOriginalSql(),
                definition.getCatalog(),
                definition.getSchema(),
                definition.getColumns(),
                comment,
                Optional.empty(),
                true,
                definition.getPath());
    }

    private record StoredViewDefinition(
            @JsonProperty("originalSql") String originalSql,
            @JsonProperty("catalog") String catalog,
            @JsonProperty("schema") String schema,
            @JsonProperty("columns") List<StoredViewColumn> columns,
            @JsonProperty("comment") String comment,
            @JsonProperty("path") List<StoredPathEntry> path)
    {
        @JsonCreator
        private StoredViewDefinition {}
    }

    private record StoredViewColumn(
            @JsonProperty("name") String name,
            @JsonProperty("type") String type,
            @JsonProperty("comment") String comment)
    {
        @JsonCreator
        private StoredViewColumn {}
    }

    private record StoredPathEntry(
            @JsonProperty("catalogName") String catalogName,
            @JsonProperty("schemaName") String schemaName)
    {
        @JsonCreator
        private StoredPathEntry {}
    }
}
