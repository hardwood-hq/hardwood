/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Supplier;

import dev.hardwood.internal.compression.CodecLibraries.Library;
import dev.hardwood.internal.compression.libdeflate.LibdeflateDecompressor;
import dev.hardwood.internal.compression.libdeflate.LibdeflatePool;
import dev.hardwood.internal.compression.lz4.Lz4Decompressor;
import dev.hardwood.internal.compression.lz4.Lz4RawDecompressor;
import dev.hardwood.metadata.CompressionCodec;

/// Factory for creating and caching stateless decompressor instances based on compression codec.
public class DecompressorFactory {

    private final LibdeflatePool libdeflatePool;
    private final Supplier<LibdeflatePool> libdeflatePoolSupplier;
    private final AtomicReferenceArray<Decompressor> cache = new AtomicReferenceArray<>(CompressionCodec.values().length);

    /// Create a new factory with the given libdeflate pool.
    ///
    /// @param libdeflatePool pool for libdeflate decompressor handles
    public DecompressorFactory(LibdeflatePool libdeflatePool) {
        this.libdeflatePool = libdeflatePool;
        this.libdeflatePoolSupplier = null;
    }

    private DecompressorFactory(Supplier<LibdeflatePool> libdeflatePoolSupplier) {
        this.libdeflatePool = null;
        this.libdeflatePoolSupplier = Objects.requireNonNull(libdeflatePoolSupplier, "libdeflatePoolSupplier");
    }

    /// Create a new factory that lazily acquires its [LibdeflatePool] only when a `GZIP`
    /// decompressor is requested, avoiding native/FFM probing on non-GZIP workloads.
    public static DecompressorFactory lazy(Supplier<LibdeflatePool> libdeflatePoolSupplier) {
        return new DecompressorFactory(libdeflatePoolSupplier);
    }

    /// Get a decompressor for the given compression codec.
    ///
    /// Every decompressor returned here is stateless and thread-safe (per-worker native handles
    /// live in [dev.hardwood.internal.DecodeBuffers] or [LibdeflatePool]), so instances are cached
    /// per codec on this factory to avoid per-page allocations and repeated codec lookups.
    ///
    /// @param codec the compression codec
    /// @return the appropriate decompressor
    /// @throws UnsupportedOperationException if the codec is not supported or the required library is missing
    public Decompressor getDecompressor(CompressionCodec codec) {
        int ordinal = codec.ordinal();
        Decompressor cached = cache.get(ordinal);
        if (cached != null) {
            return cached;
        }
        Decompressor created = createDecompressor(codec);
        if (cache.compareAndSet(ordinal, null, created)) {
            return created;
        }
        return cache.get(ordinal);
    }

    private Decompressor createDecompressor(CompressionCodec codec) {
        return switch (codec) {
            case UNCOMPRESSED -> new UncompressedDecompressor();
            case GZIP -> {
                LibdeflatePool pool = libdeflatePoolSupplier != null
                        ? libdeflatePoolSupplier.get()
                        : libdeflatePool;
                if (pool != null) {
                    yield new LibdeflateDecompressor(pool);
                }
                yield new GzipDecompressor();
            }
            case SNAPPY -> {
                CodecLibraries.require(Library.SNAPPY, "SNAPPY", "read");
                yield new SnappyDecompressor();
            }
            case ZSTD -> {
                CodecLibraries.require(Library.ZSTD, "ZSTD", "read");
                yield new ZstdDecompressor();
            }
            case LZ4 -> {
                CodecLibraries.require(Library.LZ4, "LZ4", "read");
                yield new Lz4Decompressor();
            }
            case LZ4_RAW -> {
                CodecLibraries.require(Library.LZ4, "LZ4_RAW", "read");
                yield new Lz4RawDecompressor();
            }
            case BROTLI -> {
                CodecLibraries.require(Library.BROTLI, "BROTLI", "read");
                yield new BrotliDecompressor();
            }
            case LZO -> throw new UnsupportedOperationException("LZO compression is not supported");
        };
    }
}
