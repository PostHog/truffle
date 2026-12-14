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
package io.trino.plugin.posthog.functions;

import io.airlift.slice.Slice;
import io.airlift.slice.SliceUtf8;
import io.airlift.slice.Slices;
import io.trino.plugin.posthog.functions.HyperscanPatternTranslator.Branch;
import io.trino.re2j.Matcher;
import io.trino.re2j.Pattern;
import io.trino.spi.TrinoException;

import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;

/**
 * A compiled pattern set that returns what ClickHouse's {@code multiMatchAnyIndex} returns.
 * <p>
 * ClickHouse scans the haystack with Hyperscan and returns the pattern of the first match
 * Hyperscan reports, then stops. Hyperscan reports each pattern once, at its earliest match,
 * in order of the time the match is confirmed, with ties going to the lower index. That time
 * is measured in bytes read:
 * <ul>
 * <li>A match ending at byte {@code e} is confirmed after reading {@code e} bytes. This is
 * the end of the shortest match, not of the leftmost greedy one, so {@code a+} on "aaa"
 * is confirmed at 1.</li>
 * <li>A match that ends with {@code \b}, {@code \B} or a multi-line {@code $} needs the
 * next byte, so it is confirmed one byte later. On "a bot x", {@code bot\b} loses to
 * {@code bot}.</li>
 * <li>A match that needs the end of the data ({@code $}, {@code \Z}, {@code \z}, or a
 * {@code \b} at the end) is confirmed only after the whole haystack is scanned, after every
 * other match. On "ab\n", {@code b$} loses to {@code \n}, and on "abc", {@code c$} loses
 * to {@code abc}. In an empty haystack every match is of this kind, so {@code ['$', '^']}
 * gives 1.</li>
 * </ul>
 * Literal patterns, most of a typical list, are found in one pass with Aho-Corasick. Each
 * regular expression is then checked in index order, only up to the best time so far, and
 * only when the haystack contains the literal that all of its matches contain. Its
 * confirmation time is the smallest {@code t} for which the scan form of the pattern
 * matches in the region [0, t) with opaque bounds. A match in [0, t) is also one in
 * [0, t + 1), so a binary search finds {@code t}; if there is none, the pattern is tried on
 * the whole haystack as Hyperscan does at the end of the data.
 */
final class ClickHouseMultiMatch
{
    private static final int NONE = Integer.MAX_VALUE;

    private final List<Slice> patterns;
    private final LiteralSearcher literals;
    private final RegexPattern[] regexes;

    private ClickHouseMultiMatch(List<Slice> patterns, LiteralSearcher literals, RegexPattern[] regexes)
    {
        this.patterns = List.copyOf(patterns);
        this.literals = literals;
        this.regexes = regexes;
    }

    static ClickHouseMultiMatch compile(List<Slice> patterns)
    {
        // ClickHouse checks every pattern for expensive repeats before compiling any
        for (Slice pattern : patterns) {
            if (HyperscanPatternTranslator.isSlow(pattern.toStringUtf8())) {
                throw new TrinoException(INVALID_FUNCTION_ARGUMENT, ("Pattern '%s': Regular expression evaluation in vectorscan will be too slow. " +
                        "ClickHouse rejects it unless setting 'reject_expensive_hyperscan_regexps' is disabled").formatted(pattern.toStringUtf8()));
            }
        }
        List<byte[]> literalPatterns = new ArrayList<>();
        List<Integer> literalIndexes = new ArrayList<>();
        List<RegexPattern> regexes = new ArrayList<>();
        for (int i = 0; i < patterns.size(); i++) {
            for (Branch branch : translate(patterns.get(i))) {
                if (branch.isLiteral()) {
                    literalPatterns.add(branch.literal().getBytes());
                    literalIndexes.add(i + 1);
                }
                else {
                    regexes.add(new RegexPattern(i + 1, branch));
                }
            }
        }
        LiteralSearcher literals = literalPatterns.isEmpty() ? null : new LiteralSearcher(literalPatterns, literalIndexes);
        return new ClickHouseMultiMatch(patterns, literals, regexes.toArray(new RegexPattern[0]));
    }

    private static List<Branch> translate(Slice pattern)
    {
        try {
            return HyperscanPatternTranslator.translate(pattern);
        }
        catch (StackOverflowError e) {
            throw new TrinoException(NOT_SUPPORTED, "Pattern '%s' is too complex for Java's regex engine, which ran out of stack compiling it".formatted(HyperscanPatternTranslator.describe(pattern.toStringUtf8())));
        }
    }

    List<Slice> patterns()
    {
        return patterns;
    }

    /**
     * The 1-based index of the pattern ClickHouse reports, or 0 when none matches.
     */
    long find(Slice haystack)
    {
        Slice bytes = haystack;
        boolean ascii = SliceUtf8.isAscii(bytes);
        if (!ascii && !SliceUtf8.isUtf8(bytes)) {
            // Hyperscan's UTF-8 mode is undefined for invalid UTF-8; match the text Trino would show
            bytes = SliceUtf8.fixInvalidUtf8(bytes);
        }

        if (bytes.length() == 0) {
            return findInEmpty();
        }

        int bestTime = NONE;
        int bestIndex = NONE;
        if (literals != null) {
            long found = literals.find(bytes);
            if (found >= 0) {
                bestTime = (int) (found >>> 32);
                bestIndex = (int) found;
            }
        }
        if (regexes.length == 0) {
            return bestIndex == NONE ? 0 : bestIndex;
        }

        Haystack text = null;
        for (RegexPattern regex : regexes) {
            // a tie goes to the lower index, and a later branch of the same pattern must be earlier;
            // times are at most length + 1, so NONE - 1 still allows every time
            int limit = regex.index() < bestIndex ? bestTime : bestTime - 1;
            if (limit < 0 || (regex.requiredLiteral() != null && bytes.indexOf(regex.requiredLiteral()) < 0)) {
                continue;
            }
            if (text == null) {
                text = new Haystack(bytes, ascii);
            }
            int time = regex.confirmationTime(text, limit);
            if (time >= 0) {
                bestTime = time;
                bestIndex = regex.index();
            }
        }
        return bestIndex == NONE ? 0 : bestIndex;
    }

    // Hyperscan scans nothing in empty data, so every match comes at the end of the data, in index order
    private long findInEmpty()
    {
        int bestIndex = NONE;
        if (literals != null) {
            // only an empty literal matches, at time 0, so the packed result is just its index
            long found = literals.find(Slices.EMPTY_SLICE);
            if (found >= 0) {
                bestIndex = (int) found;
            }
        }
        for (RegexPattern regex : regexes) {
            if (regex.index() > bestIndex) {
                break;
            }
            if (regex.endOfData().find(Slices.EMPTY_SLICE)) {
                return regex.index();
            }
        }
        return bestIndex == NONE ? 0 : bestIndex;
    }

    /**
     * The haystack as UTF-8 bytes, with the byte offset of each Unicode code point boundary.
     */
    private static final class Haystack
    {
        private final Slice bytes;
        private final int codePointCount;
        // null when the haystack is ASCII and code point indexes are byte offsets
        private final int[] codePointOffsets;

        Haystack(Slice bytes, boolean ascii)
        {
            this.bytes = bytes;
            int length = bytes.length();
            if (ascii) {
                this.codePointCount = length;
                this.codePointOffsets = null;
                return;
            }
            int[] offsets = new int[length + 1];
            int count = 0;
            int offset = 0;
            while (offset < length) {
                offsets[count++] = offset;
                offset += SliceUtf8.lengthOfCodePoint(bytes, offset);
            }
            offsets[count] = length;
            this.codePointCount = count;
            this.codePointOffsets = offsets;
        }

        int byteLength()
        {
            return bytes.length();
        }

        int codePointCount()
        {
            return codePointCount;
        }

        int byteOffset(int codePointIndex)
        {
            if (codePointOffsets == null) {
                return codePointIndex;
            }
            return codePointOffsets[codePointIndex];
        }

        Slice prefix(int codePointIndex)
        {
            return bytes.slice(0, byteOffset(codePointIndex));
        }

        // the smallest code point index whose byte offset is at least byteOffset
        int codePointIndexAtOrAfter(int byteOffset)
        {
            if (codePointOffsets == null) {
                return Math.min(byteOffset, codePointCount);
            }
            int low = 0;
            int high = codePointCount;
            while (low < high) {
                int middle = (low + high) >>> 1;
                if (codePointOffsets[middle] < byteOffset) {
                    low = middle + 1;
                }
                else {
                    high = middle;
                }
            }
            return low;
        }
    }

    private static final class RegexPattern
    {
        private final int index;
        private final Pattern scan;
        private final Pattern scanFollowed;
        private final Pattern endOfData;
        private final Pattern endOfDataWithoutLineStart;
        private final Slice requiredLiteral;
        private final boolean anchoredAtStart;
        private final boolean startsWithLineStart;
        private final boolean endsWithWordBoundaryOnly;
        private final boolean endOfDataOnly;
        private final int maxLength;

        RegexPattern(int index, Branch branch)
        {
            this.index = index;
            this.scan = branch.scan();
            this.scanFollowed = branch.scanFollowed();
            this.endOfData = branch.endOfData();
            this.endOfDataWithoutLineStart = branch.endOfDataWithoutLineStart();
            this.requiredLiteral = branch.requiredLiteral();
            this.anchoredAtStart = branch.anchoredAtStart();
            this.startsWithLineStart = branch.startsWithLineStart();
            this.endsWithWordBoundaryOnly = branch.endsWithWordBoundaryOnly();
            this.endOfDataOnly = branch.endOfDataOnly();
            this.maxLength = branch.maxLength();
        }

        int index()
        {
            return index;
        }

        Pattern endOfData()
        {
            return endOfData;
        }

        Slice requiredLiteral()
        {
            return requiredLiteral;
        }

        /**
         * The time in bytes at which Hyperscan confirms the earliest match, or -1 when
         * that is later than limit. Matches confirmed at the end of the data get length + 1.
         */
        int confirmationTime(Haystack haystack, int limit)
        {
            int byteLength = haystack.byteLength();
            if (!endOfDataOnly) {
                int scanLimit = Math.min(limit, byteLength);
                int cpLimit = haystack.codePointIndexAtOrAfter(scanLimit);
                Matcher matcher = scan.matcher(haystack.prefix(cpLimit));
                if (find(matcher)) {
                    // every match in a smaller prefix starts at or after this leftmost one
                    int low = haystack.codePointIndexAtOrAfter(matcher.start());
                    int high = haystack.codePointIndexAtOrAfter(matcher.end());
                    while (low < high) {
                        int middle = (low + high) >>> 1;
                        matcher.reset(haystack.prefix(middle));
                        if (find(matcher)) {
                            high = middle;
                        }
                        else {
                            low = middle + 1;
                        }
                    }
                    int time = byteTime(haystack, low);
                    return time <= scanLimit ? time : -1;
                }
                if (cpLimit < haystack.codePointCount()) {
                    return -1;
                }
            }
            if (limit <= byteLength) {
                return -1;
            }
            // Only a match that ends at the end, or before a final newline, needs the end of the data
            Matcher matcher = endOfData.matcher(haystack.bytes);
            boolean matched;
            if (maxLength >= 0 && !anchoredAtStart) {
                int start = haystack.byteOffset(Math.max(0, haystack.codePointCount() - maxLength - 1));
                matched = matcher.find(start);
            }
            else {
                matched = find(matcher);
            }
            if (matched) {
                // RE2J's multi-line ^ matches after a trailing \n at end of input, whereas Hyperscan does not
                if (matcher.start() == byteLength) {
                    if (startsWithLineStart) {
                        return -1;
                    }
                    if (endOfDataWithoutLineStart != null && !endOfDataWithoutLineStart.matcher(haystack.bytes).find(byteLength)) {
                        return -1;
                    }
                }
                return byteLength + 1;
            }
            return -1;
        }

        private boolean find(Matcher matcher)
        {
            if (anchoredAtStart) {
                return matcher.lookingAt();
            }
            return matcher.find();
        }

        /**
         * Converts the smallest prefix end with a match to bytes. A match that ends just before a
         * multi-byte code point and needs to see it is confirmed by that code point's first
         * byte, which is earlier than the end of the code point.
         */
        private int byteTime(Haystack haystack, int cpEnd)
        {
            if (cpEnd == 0 || haystack.codePointOffsets == null) {
                return haystack.byteOffset(cpEnd);
            }
            int prevByte = haystack.byteOffset(cpEnd - 1);
            int endByte = haystack.byteOffset(cpEnd);
            if (endByte - prevByte > 1) {
                if (endsWithWordBoundaryOnly) {
                    return prevByte + 1;
                }
                if (scanFollowed != null) {
                    Matcher followed = scanFollowed.matcher(haystack.bytes.slice(0, endByte));
                    if (find(followed)) {
                        return prevByte + 1;
                    }
                }
            }
            return endByte;
        }
    }

    /**
     * Aho-Corasick over UTF-8 bytes. Finds the earliest end of any literal, and the lowest
     * index of the literals that end there.
     */
    private static final class LiteralSearcher
    {
        private final int[] rootTransitions = new int[256];
        // children of each node, sorted by byte: childBytes and childNodes from childStart[node] to childStart[node + 1]
        private final int[] childStart;
        private final byte[] childBytes;
        private final int[] childNodes;
        private final int[] failure;
        // lowest index of a literal that ends at this node or at a suffix of it, NONE if none
        private final int[] output;

        LiteralSearcher(List<byte[]> literals, List<Integer> indexes)
        {
            List<TreeMap<Integer, Integer>> children = new ArrayList<>();
            List<Integer> own = new ArrayList<>();
            children.add(new TreeMap<>());
            own.add(NONE);
            for (int i = 0; i < literals.size(); i++) {
                int node = 0;
                for (byte value : literals.get(i)) {
                    int key = value & 0xFF;
                    Integer child = children.get(node).get(key);
                    if (child == null) {
                        child = children.size();
                        children.add(new TreeMap<>());
                        own.add(NONE);
                        children.get(node).put(key, child);
                    }
                    node = child;
                }
                own.set(node, Math.min(own.get(node), indexes.get(i)));
            }

            int nodeCount = children.size();
            childStart = new int[nodeCount + 1];
            int edgeCount = 0;
            for (int node = 0; node < nodeCount; node++) {
                childStart[node] = edgeCount;
                edgeCount += children.get(node).size();
            }
            childStart[nodeCount] = edgeCount;
            childBytes = new byte[edgeCount];
            childNodes = new int[edgeCount];
            for (int node = 0; node < nodeCount; node++) {
                int edge = childStart[node];
                for (var entry : children.get(node).entrySet()) {
                    childBytes[edge] = (byte) (int) entry.getKey();
                    childNodes[edge] = entry.getValue();
                    edge++;
                }
            }

            failure = new int[nodeCount];
            output = new int[nodeCount];
            output[0] = own.get(0);
            int[] queue = new int[nodeCount];
            int head = 0;
            int tail = 0;
            for (int edge = childStart[0]; edge < childStart[1]; edge++) {
                int child = childNodes[edge];
                failure[child] = 0;
                output[child] = Math.min(own.get(child), output[0]);
                queue[tail++] = child;
            }
            while (head < tail) {
                int node = queue[head++];
                for (int edge = childStart[node]; edge < childStart[node + 1]; edge++) {
                    int child = childNodes[edge];
                    int key = childBytes[edge] & 0xFF;
                    int fallback = failure[node];
                    int next = child(fallback, key);
                    while (next < 0 && fallback != 0) {
                        fallback = failure[fallback];
                        next = child(fallback, key);
                    }
                    failure[child] = next < 0 ? 0 : next;
                    output[child] = Math.min(own.get(child), output[failure[child]]);
                    queue[tail++] = child;
                }
            }

            for (int edge = childStart[0]; edge < childStart[1]; edge++) {
                rootTransitions[childBytes[edge] & 0xFF] = childNodes[edge];
            }
        }

        private int child(int node, int key)
        {
            int low = childStart[node];
            int high = childStart[node + 1] - 1;
            while (low <= high) {
                int middle = (low + high) >>> 1;
                int value = childBytes[middle] & 0xFF;
                if (value < key) {
                    low = middle + 1;
                }
                else if (value > key) {
                    high = middle - 1;
                }
                else {
                    return childNodes[middle];
                }
            }
            return -1;
        }

        /**
         * The earliest end (high 32 bits) and the lowest index ending there (low 32 bits), or -1.
         */
        long find(Slice bytes)
        {
            if (output[0] != NONE) {
                // an empty literal matches at offset 0
                return output[0];
            }
            int node = 0;
            int length = bytes.length();
            for (int position = 0; position < length; position++) {
                int key = bytes.getByte(position) & 0xFF;
                while (true) {
                    if (node == 0) {
                        node = rootTransitions[key];
                        break;
                    }
                    int next = child(node, key);
                    if (next >= 0) {
                        node = next;
                        break;
                    }
                    node = failure[node];
                }
                if (output[node] != NONE) {
                    return ((long) (position + 1) << 32) | output[node];
                }
            }
            return -1;
        }
    }
}
