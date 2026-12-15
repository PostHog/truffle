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

import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import io.trino.Session;
import io.trino.execution.warnings.WarningCollector;
import io.trino.security.AccessControl;
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.catalog.DelegatedCatalogStore;
import io.trino.spi.connector.ConnectorName;
import io.trino.spi.security.AccessDeniedException;
import io.trino.sql.PlannerContext;
import io.trino.sql.tree.CreateCatalog;
import io.trino.sql.tree.Expression;
import io.trino.sql.tree.Property;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.execution.ParameterExtractor.bindParameters;
import static io.trino.metadata.PropertyUtil.evaluateProperty;
import static io.trino.server.security.ProtectedCredentials.HOGLAKE_SESSION_CATALOG;
import static io.trino.server.security.ProtectedCredentials.withoutCallerToken;
import static io.trino.spi.StandardErrorCode.INVALID_CATALOG_PROPERTY;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.ExpressionTreeUtils.extractLocation;
import static io.trino.sql.analyzer.SemanticExceptions.semanticException;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

public class CreateCatalogTask
        implements DataDefinitionTask<CreateCatalog>
{
    private final PlannerContext plannerContext;
    private final AccessControl accessControl;
    private final DelegatedCatalogMutations delegatedCatalogMutations;

    @Inject
    public CreateCatalogTask(PlannerContext plannerContext, AccessControl accessControl, DelegatedCatalogMutations delegatedCatalogMutations)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.accessControl = requireNonNull(accessControl, "accessControl is null");
        this.delegatedCatalogMutations = requireNonNull(delegatedCatalogMutations, "delegatedCatalogMutations is null");
    }

    @Override
    public String getName()
    {
        return "CREATE CATALOG";
    }

    @Override
    public ListenableFuture<Void> execute(
            CreateCatalog statement,
            QueryStateMachine stateMachine,
            List<Expression> parameters,
            WarningCollector warningCollector)
    {
        if (statement.getPrincipal().isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "CREATE CATALOG with AUTHORIZATION is not yet supported");
        }

        Session session = stateMachine.getSession();
        CatalogName catalog = new CatalogName(statement.getCatalogName().getValue().toLowerCase(ENGLISH));
        // Its connector sessions receive the caller's Hoglake session JWT, so only trusted configuration may define it
        if (catalog.toString().equals(HOGLAKE_SESSION_CATALOG)) {
            throw new TrinoException(NOT_SUPPORTED, "Catalog '%s' cannot be created with SQL".formatted(HOGLAKE_SESSION_CATALOG));
        }
        accessControl.checkCanCreateCatalog(session.toSecurityContext(), catalog.toString());

        Optional<DelegatedCatalogStore> delegatedCatalogStore = delegatedCatalogMutations.delegatedCatalogStore();
        if (delegatedCatalogStore.isPresent() && statement.isNotExists() && delegatedCatalogMutations.isAvailable(session, catalog)) {
            // Already here and usable by this user: an idempotent per-connection CREATE CATALOG IF
            // NOT EXISTS sends no request. It still waits until the store reports the catalog visible
            // everywhere, as the CREATE that made it does. A catalog the user cannot use goes to the
            // store, which decides
            return delegatedCatalogMutations.awaitCreated(stateMachine, catalog, false, delegatedCatalogStore.get());
        }

        Map<String, String> properties = new HashMap<>();
        for (Property property : statement.getProperties()) {
            if (property.isSetToDefault()) {
                throw semanticException(INVALID_CATALOG_PROPERTY, property, "Catalog properties do not support DEFAULT value");
            }
            String propertyName = property.getName().getValue();
            Object value;
            try {
                value = evaluateProperty(
                        extractLocation(property),
                        propertyName,
                        VARCHAR,
                        property.getNonDefaultValue(),
                        session,
                        plannerContext,
                        accessControl,
                        bindParameters(statement, parameters),
                        INVALID_CATALOG_PROPERTY,
                        "catalog property");
            }
            catch (AccessDeniedException e) {
                throw e;
            }
            catch (TrinoException _) {
                // The engine's message quotes the expression, which for a catalog can be a credential
                throw new TrinoException(INVALID_CATALOG_PROPERTY, extractLocation(property), "Invalid value for catalog property '%s'".formatted(propertyName), null);
            }
            properties.put(propertyName, (String) value);
        }

        ConnectorName connectorName = new ConnectorName(statement.getConnectorName().toString());
        if (delegatedCatalogStore.isPresent()) {
            DelegatedCatalogStore store = delegatedCatalogStore.get();
            DelegatedCatalogStore.CatalogRequestResult result = store.createCatalog(withoutCallerToken(session.getIdentity()), catalog, connectorName, properties, statement.isNotExists());
            return delegatedCatalogMutations.awaitCreated(stateMachine, catalog, result.changed(), store);
        }
        plannerContext.getMetadata().createCatalog(session, catalog, connectorName, properties, statement.isNotExists());
        return immediateVoidFuture();
    }
}
