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

import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.security.AccessDeniedException;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.function.ObjLongConsumer;
import java.util.function.UnaryOperator;

import static io.trino.spi.StandardErrorCode.PERMISSION_DENIED;
import static java.util.Objects.requireNonNull;

/**
 * Shared storage-denial redaction and storage-location sanitization helpers for
 * Hoglake read paths.
 */
final class HoglakeStorageRedaction
{
    private static final String UNKNOWN_LOCATION = "<unknown>";

    private HoglakeStorageRedaction() {}

    /**
     * Translates a storage access denial anywhere in {@code failure}'s cause chain
     * into a terminal {@code PERMISSION_DENIED} error with no cause, so callers
     * cannot learn bucket names, object keys, or AWS request details from a refusal.
     */
    static RuntimeException storageDenial(RuntimeException failure, String denialMessage)
    {
        requireNonNull(failure, "failure is null");
        requireNonNull(denialMessage, "denialMessage is null");
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (isStorageAccessDenied(cause)) {
                return new TrinoException(PERMISSION_DENIED, denialMessage);
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return failure;
    }

    static boolean isStorageAccessDenied(Throwable cause)
    {
        if (cause instanceof java.nio.file.AccessDeniedException
                || cause instanceof AccessDeniedException) {
            return true;
        }
        // Check AWS SDK classes by name because the SDK belongs to the filesystem dependency.
        String name = cause.getClass().getName();
        if (name.equals("software.amazon.awssdk.services.s3.model.AccessDeniedException")) {
            return true;
        }
        return isS3ForbiddenException(cause);
    }

    private static boolean isS3ForbiddenException(Throwable cause)
    {
        for (Class<?> type = cause.getClass(); type != null; type = type.getSuperclass()) {
            if (type.getName().equals("software.amazon.awssdk.services.s3.model.S3Exception")) {
                try {
                    Object status = type.getMethod("statusCode").invoke(cause);
                    return Integer.valueOf(403).equals(status);
                }
                catch (ReflectiveOperationException _) {
                    return false;
                }
            }
        }
        return false;
    }

    static ConnectorPageSource redactPageSource(ConnectorPageSource delegate, UnaryOperator<RuntimeException> redactor)
    {
        return new RedactingPageSource(delegate, redactor);
    }

    static ConnectorPageSourceProvider redactPageSourceProvider(ConnectorPageSourceProvider delegate, UnaryOperator<RuntimeException> redactor)
    {
        return new RedactingPageSourceProvider(delegate, redactor);
    }

    /**
     * Returns only the final filename component of a storage URI or path, omitting
     * any scheme, bucket/authority, directory prefix, query, or fragment.
     */
    static String sanitizeLocation(String location)
    {
        if (location == null || location.isBlank()) {
            return UNKNOWN_LOCATION;
        }
        String value = location;
        int query = value.indexOf('?');
        if (query >= 0) {
            value = value.substring(0, query);
        }
        int fragment = value.indexOf('#');
        if (fragment >= 0) {
            value = value.substring(0, fragment);
        }
        int schemeSeparator = value.indexOf("://");
        if (schemeSeparator >= 0) {
            int pathStart = value.indexOf('/', schemeSeparator + 3);
            if (pathStart < 0) {
                return UNKNOWN_LOCATION;
            }
            value = value.substring(pathStart);
        }
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        int lastSlash = value.lastIndexOf('/');
        String fileName = lastSlash >= 0 ? value.substring(lastSlash + 1) : value;
        if (fileName.isBlank()) {
            return UNKNOWN_LOCATION;
        }
        return fileName;
    }

    private static final class RedactingPageSourceProvider
            implements ConnectorPageSourceProvider
    {
        private final ConnectorPageSourceProvider delegate;
        private final UnaryOperator<RuntimeException> redactor;

        private RedactingPageSourceProvider(ConnectorPageSourceProvider delegate, UnaryOperator<RuntimeException> redactor)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.redactor = requireNonNull(redactor, "redactor is null");
        }

        @Override
        @SuppressWarnings("deprecation")
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorSplit split,
                ConnectorTableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter)
        {
            try {
                return redactPageSource(
                        delegate.createPageSource(transaction, session, split, table, tableCredentials, columns, dynamicFilter),
                        redactor);
            }
            catch (RuntimeException failure) {
                throw redactor.apply(failure);
            }
        }

        @Override
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorSplit split,
                ConnectorTableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                MemoryContext memoryContext)
        {
            try {
                return redactPageSource(
                        delegate.createPageSource(transaction, session, split, table, tableCredentials, columns, dynamicFilter, memoryContext),
                        redactor);
            }
            catch (RuntimeException failure) {
                throw redactor.apply(failure);
            }
        }
    }

    private static final class RedactingPageSource
            implements ConnectorPageSource
    {
        private final ConnectorPageSource delegate;
        private final UnaryOperator<RuntimeException> redactor;

        private RedactingPageSource(ConnectorPageSource delegate, UnaryOperator<RuntimeException> redactor)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.redactor = requireNonNull(redactor, "redactor is null");
        }

        @Override
        public long getCompletedBytes()
        {
            return delegate.getCompletedBytes();
        }

        @Override
        public OptionalLong getCompletedPositions()
        {
            return delegate.getCompletedPositions();
        }

        @Override
        public long getReadTimeNanos()
        {
            return delegate.getReadTimeNanos();
        }

        @Override
        public boolean isFinished()
        {
            return delegate.isFinished();
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            try {
                SourcePage page = delegate.getNextSourcePage();
                return page == null ? null : new RedactingSourcePage(page, redactor);
            }
            catch (RuntimeException failure) {
                throw redactor.apply(failure);
            }
        }

        @Override
        public long getMemoryUsage()
        {
            return delegate.getMemoryUsage();
        }

        @Override
        public void close()
                throws IOException
        {
            delegate.close();
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            return delegate.isBlocked();
        }

        @Override
        public Metrics getMetrics()
        {
            return delegate.getMetrics();
        }
    }

    private static final class RedactingSourcePage
            implements SourcePage
    {
        private final SourcePage delegate;
        private final UnaryOperator<RuntimeException> redactor;

        private RedactingSourcePage(SourcePage delegate, UnaryOperator<RuntimeException> redactor)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.redactor = requireNonNull(redactor, "redactor is null");
        }

        @Override
        public int getPositionCount()
        {
            return delegate.getPositionCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return delegate.getSizeInBytes();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return delegate.getRetainedSizeInBytes();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            delegate.retainedBytesForEachPart(consumer);
        }

        @Override
        public int getChannelCount()
        {
            return delegate.getChannelCount();
        }

        @Override
        public Block getBlock(int channel)
        {
            try {
                return delegate.getBlock(channel);
            }
            catch (RuntimeException failure) {
                throw redactor.apply(failure);
            }
        }

        @Override
        public Page getPage()
        {
            try {
                return delegate.getPage();
            }
            catch (RuntimeException failure) {
                throw redactor.apply(failure);
            }
        }

        @Override
        public Page getColumns(int[] channels)
        {
            try {
                return delegate.getColumns(channels);
            }
            catch (RuntimeException failure) {
                throw redactor.apply(failure);
            }
        }

        @Override
        public boolean trySelectPositions(int[] positions, int offset, int size)
        {
            try {
                return delegate.trySelectPositions(positions, offset, size);
            }
            catch (RuntimeException failure) {
                throw redactor.apply(failure);
            }
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            try {
                delegate.selectPositions(positions, offset, size);
            }
            catch (RuntimeException failure) {
                throw redactor.apply(failure);
            }
        }
    }
}
