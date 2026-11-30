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
package io.trino.execution;

import io.trino.sql.parser.ParsingException;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.tree.CreateCatalog;
import io.trino.sql.tree.Execute;
import io.trino.sql.tree.ExecuteImmediate;
import io.trino.sql.tree.Explain;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.NodeLocation;
import io.trino.sql.tree.Prepare;
import io.trino.sql.tree.Property;
import io.trino.sql.tree.Statement;
import io.trino.sql.tree.StringLiteral;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.SqlFormatter.formatSql;

/**
 * Keeps catalog property values out of the query text Trino records. A {@code CREATE CATALOG}
 * statement carries connector configuration, typically including credentials, and the recorded
 * text of a query is shown in query listings, the web UI, {@code system.runtime.queries} and every
 * event listener. The statement that executes is never changed; only the text kept about it is.
 */
public final class CatalogPropertyRedaction
{
    public static final String REDACTED_VALUE = "***";
    public static final String REDACTED_STATEMENT = "<statement redacted: it may define catalog properties>";
    public static final String REDACTED_PREPARED_QUERY = "<statement redacted: it may contain prepared parameters>";

    private static final NodeLocation UNKNOWN_LOCATION = new NodeLocation(1, 1);

    private CatalogPropertyRedaction() {}

    /**
     * A lexical check for text that could not be parsed, or has not been yet: true if the text
     * might contain a {@code CREATE CATALOG} statement anywhere, including inside a string that
     * would be executed. False positives are acceptable, they only hide harmless text.
     */
    public static boolean mayDefineCatalogProperties(String sql)
    {
        return containsWordsInOrder(sql, "CREATE", "CATALOG");
    }

    public static boolean mayBindPreparedParameters(String sql)
    {
        return containsWordsInOrder(sql, "EXECUTE", "USING");
    }

    private static boolean containsWordsInOrder(String sql, String first, String second)
    {
        // Scan the full text in one pass. Include strings and comments.
        int length = sql.length();
        boolean seenFirst = false;
        int position = 0;
        while (position < length) {
            if (!isWordCharacter(sql.charAt(position))) {
                position++;
                continue;
            }
            int start = position;
            while (position < length && isWordCharacter(sql.charAt(position))) {
                position++;
            }
            int wordLength = position - start;
            if (seenFirst && wordLength == second.length() && sql.regionMatches(true, start, second, 0, wordLength)) {
                return true;
            }
            seenFirst |= wordLength == first.length() && sql.regionMatches(true, start, first, 0, wordLength);
        }
        return false;
    }

    private static boolean isWordCharacter(char character)
    {
        return character == '_' || (character < 128 && Character.isLetterOrDigit(character));
    }

    /**
     * The recorded text for a parsed statement that is, or wraps, a {@code CREATE CATALOG}
     * (or an {@code EXECUTE ... USING} statement whose target prepared statement is unknown),
     * with every property or parameter value masked. Empty when the statement needs no redaction,
     * in which case the original text is recorded unchanged.
     */
    public static Optional<String> redactedSql(Statement statement, SqlParser sqlParser)
    {
        return redactedSql(statement, Optional.empty(), sqlParser);
    }

    /**
     * The recorded text for a parsed statement, using the resolved prepared SQL when available to
     * determine whether {@code EXECUTE ... USING} parameters must be masked.
     */
    public static Optional<String> redactedSql(Statement statement, Optional<String> preparedSql, SqlParser sqlParser)
    {
        return redact(statement, preparedSql, sqlParser).map(redacted -> formatSql(redacted));
    }

    /**
     * Redacts a submitted query whose session carries a prepared statement that defines catalog
     * properties, before rejecting the request. If the query cannot be parsed, replaces the whole
     * query text so parameter literals cannot leak.
     */
    public static String redactForRejectedPreparedStatement(String query, SqlParser sqlParser)
    {
        try {
            return redactedSql(sqlParser.createStatement(query), sqlParser).orElse(query);
        }
        catch (ParsingException | IllegalArgumentException _) {
            return REDACTED_STATEMENT;
        }
    }

    /**
     * Whether a parsed statement is, or wraps, a {@code CREATE CATALOG}.
     */
    public static boolean definesCatalogProperties(Statement statement, SqlParser sqlParser)
    {
        return switch (statement) {
            case CreateCatalog _ -> true;
            case Explain explain -> definesCatalogProperties(explain.getStatement(), sqlParser);
            case Prepare prepare -> definesCatalogProperties(prepare.getStatement(), sqlParser);
            case ExecuteImmediate executeImmediate -> definesCatalogProperties(executeImmediate.getStatement().getValue(), sqlParser);
            default -> false;
        };
    }

    /**
     * Whether text, parsed if possible and checked lexically if not, defines catalog properties.
     */
    public static boolean definesCatalogProperties(String sql, SqlParser sqlParser)
    {
        if (!mayDefineCatalogProperties(sql)) {
            // The lexical check is a superset, so only text that passes it is worth parsing
            return false;
        }
        try {
            return definesCatalogProperties(sqlParser.createStatement(sql), sqlParser);
        }
        catch (ParsingException | IllegalArgumentException _) {
            return mayDefineCatalogProperties(sql);
        }
    }

    private static Optional<Statement> redact(Statement statement, Optional<String> preparedSql, SqlParser sqlParser)
    {
        return switch (statement) {
            case CreateCatalog createCatalog -> Optional.of(redact(createCatalog));
            case Explain explain -> redact(explain.getStatement(), preparedSql, sqlParser)
                    .map(inner -> new Explain(location(explain), inner, explain.getOptions()));
            case Prepare prepare -> redact(prepare.getStatement(), preparedSql, sqlParser)
                    .map(inner -> new Prepare(location(prepare), prepare.getName(), inner));
            case ExecuteImmediate executeImmediate -> redact(executeImmediate, sqlParser);
            case Execute execute -> redact(execute, preparedSql, sqlParser);
            default -> Optional.empty();
        };
    }

    private static Optional<Statement> redact(Execute execute, Optional<String> preparedSql, SqlParser sqlParser)
    {
        if (execute.getParameters().isEmpty()) {
            return Optional.empty();
        }
        if (preparedSql.isPresent() && !definesCatalogProperties(preparedSql.get(), sqlParser)) {
            return Optional.empty();
        }
        return Optional.of(new Execute(location(execute), execute.getName(), redactParameters(execute.getParameters())));
    }

    private static Optional<Statement> redact(ExecuteImmediate executeImmediate, SqlParser sqlParser)
    {
        String innerSql = executeImmediate.getStatement().getValue();
        if (!mayDefineCatalogProperties(innerSql)) {
            return Optional.empty();
        }
        String redactedInner;
        try {
            Optional<Statement> inner = redact(sqlParser.createStatement(innerSql), Optional.empty(), sqlParser);
            if (inner.isEmpty()) {
                return Optional.empty();
            }
            redactedInner = formatSql(inner.get());
        }
        catch (ParsingException | IllegalArgumentException _) {
            if (!mayDefineCatalogProperties(innerSql)) {
                return Optional.empty();
            }
            redactedInner = REDACTED_STATEMENT;
        }
        // The parameters are the values of the inner statement's placeholders, so they are masked too
        return Optional.of(new ExecuteImmediate(
                location(executeImmediate),
                new StringLiteral(executeImmediate.getStatement().getLocation().orElse(UNKNOWN_LOCATION), redactedInner),
                redactParameters(executeImmediate.getParameters())));
    }

    private static List<Expression> redactParameters(List<Expression> parameters)
    {
        return parameters.stream()
                .map(_ -> (Expression) new StringLiteral(UNKNOWN_LOCATION, REDACTED_VALUE))
                .collect(toImmutableList());
    }

    private static CreateCatalog redact(CreateCatalog createCatalog)
    {
        List<Property> properties = createCatalog.getProperties().stream()
                .map(property -> property.isSetToDefault()
                        ? property
                        : new Property(location(property.getLocation()), property.getName(), new StringLiteral(location(property.getLocation()), REDACTED_VALUE)))
                .collect(toImmutableList());
        return new CreateCatalog(
                location(createCatalog),
                createCatalog.getCatalogName(),
                createCatalog.isNotExists(),
                createCatalog.getConnectorName(),
                properties,
                createCatalog.getPrincipal(),
                createCatalog.getComment());
    }

    private static NodeLocation location(Statement statement)
    {
        return location(statement.getLocation());
    }

    private static NodeLocation location(Optional<NodeLocation> location)
    {
        return location.orElse(UNKNOWN_LOCATION);
    }
}
