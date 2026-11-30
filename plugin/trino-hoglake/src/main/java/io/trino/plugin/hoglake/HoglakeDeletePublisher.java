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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.airlift.slice.Slice;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.hoglake.rest.HoglakeClient;
import io.trino.plugin.hoglake.rest.HoglakeDtos;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.MemoryContext;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static io.trino.plugin.hoglake.HoglakeErrorCode.HOGLAKE_INVALID_RESPONSE;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.USER_CANCELED;
import static java.util.stream.Collectors.toMap;

/**
 * Coordinator-only: combine worker sets, preserve old deletes, publish once.
 */
final class HoglakeDeletePublisher
{
    private final HoglakeClient client;
    private final TrinoFileSystem fileSystem;
    private final Consumer<HoglakeDtos.ScanFile> scanFileValidator;

    HoglakeDeletePublisher(HoglakeClient client, TrinoFileSystem fileSystem)
    {
        this(client, fileSystem, _ -> {});
    }

    HoglakeDeletePublisher(HoglakeClient client, TrinoFileSystem fileSystem, Consumer<HoglakeDtos.ScanFile> scanFileValidator)
    {
        this.client = client;
        this.fileSystem = fileSystem;
        this.scanFileValidator = scanFileValidator;
    }

    private static void checkCancelled()
    {
        if (Thread.currentThread().isInterrupted()) {
            throw new TrinoException(USER_CANCELED, "Hoglake mutation cancelled before publication");
        }
    }

    void publish(HoglakeDeleteHandle handle, Collection<Slice> fragments)
    {
        publish(handle, fragments, MemoryContext.NO_LIMIT);
    }

    void publish(HoglakeDeleteHandle handle, Collection<Slice> fragments, MemoryContext memoryContext)
    {
        publish(handle, fragments, memoryContext, request -> {
            if (handle.claimUploads()) {
                client.commitClaimed(request, true);
            }
            else {
                client.commitMutation(request);
            }
        });
    }

    void publish(HoglakeDeleteHandle handle, Collection<Slice> fragments, MemoryContext memoryContext, Consumer<HoglakeDtos.Commit> publication)
    {
        try (HoglakeSplitResources resources = new HoglakeSplitResources(bytes -> {
            HoglakeDeleteBitmap.checkSize(bytes);
            memoryContext.setBytes(bytes);
        })) {
            publish(handle, fragments, resources, publication);
        }
    }

    private void publish(HoglakeDeleteHandle handle, Collection<Slice> fragments, HoglakeSplitResources workingMemory, Consumer<HoglakeDtos.Commit> publication)
    {
        LocalMemoryContext decodeMemory = workingMemory.allocation().newLocalMemoryContext("delete_decode");
        LocalMemoryContext appendMemory = workingMemory.allocation().newLocalMemoryContext("merge_appends");
        long appendBytes = 0;
        LocalMemoryContext bitmapMemory = workingMemory.allocation().newLocalMemoryContext("delete_bitmaps");
        LocalMemoryContext temporaryMemory = workingMemory.allocation().newLocalMemoryContext("delete_encoding");
        HoglakeTableHandle table = handle.table();
        Map<Long, HoglakeDeleteBitmap> changes = new TreeMap<>();
        Map<String, HoglakeDtos.FileRegistration> appends = new TreeMap<>();
        List<HoglakeDtos.ScanFile> scanFiles = client.isLocalOnly()
                ? client.scanPinned(table.schemaName(), table.tableName(), table.snapshotId(), table.tableUuid())
                : HoglakeSplitManager.scan(client, table);
        for (HoglakeDtos.ScanFile scanFile : scanFiles) {
            scanFileValidator.accept(scanFile);
        }
        Map<Long, HoglakeDtos.ScanFile> files = scanFiles.stream()
                .collect(toMap(file -> file.dataFile().dataFileId(), file -> file));
        long lastRenewal = System.nanoTime();
        long fragmentBytes = 0;
        for (Slice fragment : fragments) {
            fragmentBytes = Math.addExact(fragmentBytes, fragment.length());
            HoglakeDeleteBitmap.checkSize(fragmentBytes);
            if (fragment.length() <= Long.BYTES) {
                throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid DELETE fragment");
            }
            long fileId = fragment.getLong(0);
            if (fileId == HoglakeMergeSink.APPEND_FRAGMENT) {
                try {
                    // Includes decoded strings, registration and map/list entry overhead.
                    appendBytes = Math.addExact(appendBytes, 4L * fragment.length() + 256);
                    appendMemory.setBytes(appendBytes);
                    HoglakeDtos.FileRegistration append = new ObjectMapper().readValue(fragment.getBytes(Long.BYTES, fragment.length() - Long.BYTES), HoglakeDtos.FileRegistration.class);
                    HoglakeDtos.FileRegistration previous = appends.putIfAbsent(append.path(), append);
                    if (previous != null && !previous.equals(append)) {
                        throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Conflicting MERGE append fragments");
                    }
                }
                catch (IOException e) {
                    throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "Invalid MERGE append fragment", e);
                }
                continue;
            }
            HoglakeDtos.ScanFile file = files.get(fileId);
            if (file == null) {
                throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "DELETE fragment targets a file outside the pinned snapshot");
            }
            try (HoglakeSplitResources resources = new HoglakeSplitResources(decodeMemory::setBytes)) {
                temporaryMemory.setBytes(fragment.length());
                HoglakeDeletionVector vector = HoglakeDeletionVector.read(fragment.getBytes(Long.BYTES, fragment.length() - Long.BYTES), "DELETE fragment", resources.allocation());
                if (vector.maximumDeletedPosition().orElse(-1) >= file.dataFile().recordCount()) {
                    throw new TrinoException(HOGLAKE_INVALID_RESPONSE, "DELETE position exceeds file row count");
                }
                // Reserve the union destination and growth copies before mutating it.
                bitmapMemory.setBytes(2 * (retainedBytes(changes) + vector.retainedSizeInBytes()));
                vector.unionInto(changes.computeIfAbsent(fileId, _ -> new HoglakeDeleteBitmap()));
                bitmapMemory.setBytes(retainedBytes(changes));
            }
        }
        temporaryMemory.setBytes(0);
        List<Location> uploads = new ArrayList<>();
        List<HoglakeDtos.DeleteRegistration> registrations = new ArrayList<>();
        boolean publicationStarted = false;
        try {
            for (var change : changes.entrySet()) {
                checkCancelled();
                HoglakeSplit split = HoglakeSplitManager.toSplit(files.get(change.getKey()));
                HoglakeDeleteBitmap bitmap = change.getValue();
                if (split.deleteFilePath().isPresent()) {
                    try (HoglakeSplitResources resources = new HoglakeSplitResources(decodeMemory::setBytes)) {
                        HoglakeDeletionVector previous = HoglakeDeletionVectorLoader.load(fileSystem, split, split.recordCount(), resources);
                        bitmapMemory.setBytes(2 * (retainedBytes(changes) + previous.retainedSizeInBytes()));
                        previous.unionInto(bitmap);
                        bitmapMemory.setBytes(retainedBytes(changes));
                    }
                }
                temporaryMemory.setBytes(bitmap.encodingWorkingBytes());
                byte[] bytes = bitmap.encode(split.path());
                String dataPath = handle.dataPath();
                Location location = Location.of(dataPath.endsWith("/") ? dataPath : dataPath + "/").appendPath("trino-delete/" + UUID.randomUUID() + ".puffin");
                if (handle.claimUploads()) {
                    if (System.nanoTime() - lastRenewal > TimeUnit.MINUTES.toNanos(5)) {
                        client.renewUploads(handle.operationId());
                        lastRenewal = System.nanoTime();
                    }
                    location = Location.of(client.claimUpload(handle.operationId(), dataPath, "delete"));
                }
                uploads.add(location);
                fileSystem.newOutputFile(location).createOrOverwrite(bytes);
                registrations.add(new HoglakeDtos.DeleteRegistration(change.getKey(), location.toString(), bitmap.cardinality(), bytes.length));
                temporaryMemory.setBytes(0);
            }
            // Even a zero-row mutation validates identity and the target-table conflict window.
            // Once submitted, neither cancellation nor missing receipts authorizes cleanup.
            checkCancelled();
            if (handle.claimUploads()) {
                client.renewUploads(handle.operationId());
            }
            publicationStarted = true;
            HoglakeDtos.Commit request = new HoglakeDtos.Commit(
                    table.snapshotId(),
                    appends.isEmpty() ? List.of() : List.of(new HoglakeDtos.Append(table.storedNamespace(), table.storedTableName(), table.tableUuid(), List.copyOf(appends.values()))),
                    List.of(new HoglakeDtos.Deletes(table.storedNamespace(), table.storedTableName(), table.tableUuid(), registrations)),
                    handle.operationId());
            publication.accept(request);
        }
        catch (IOException | RuntimeException failure) {
            if (!publicationStarted && handle.claimUploads()) {
                try {
                    client.abandonUploads(handle.operationId(), uploads.stream().map(Location::toString).toList());
                }
                catch (RuntimeException cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
            }
            if (!publicationStarted && !handle.claimUploads()) {
                for (Location upload : uploads) {
                    try {
                        fileSystem.deleteFile(upload);
                    }
                    catch (IOException | RuntimeException cleanupFailure) {
                        failure.addSuppressed(cleanupFailure);
                    }
                }
            }
            if (failure instanceof TrinoException trinoException) {
                throw trinoException;
            }
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to publish Hoglake mutation", failure);
        }
    }

    private static long retainedBytes(Map<Long, HoglakeDeleteBitmap> changes)
    {
        return changes.values().stream().mapToLong(HoglakeDeleteBitmap::retainedBytes).sum();
    }
}
