/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

import java.nio.ByteBuffer;

import dev.hardwood.InputFile;

/// An [InputFile] some of whose bytes the reader slices without a request: a file in memory all
/// of them, for as long as it is open, and a file whose tail the reader took the tail, until the
/// read is done with the file. The reader asks a file what it holds through here, never by its
/// class; a caller's own `InputFile` that declares [InputFile#supportsNonBlockingSlices()] is treated as holding
/// all of its bytes from offset `0`.
public interface HeldBytes {

    /// A slice of `[offset, offset + length)` where the file holds all of it and slicing it takes
    /// no I/O, `null` otherwise: never a request, also where the held bytes are dropped meanwhile.
    /// A local file has no slice of a range within a few bytes of 2 GB, though it holds every byte
    /// ([MappedInputFile#sliceHeld]).
    ByteBuffer sliceHeld(long offset, int length);

    /// The offset from which the file holds every byte to its end, [Long#MAX_VALUE] once it holds
    /// none; `0` for a file in memory.
    default long heldFrom() {
        return 0;
    }

    /// Whether the file holds every byte for as long as it is open, so that a range of it can be
    /// sliced as late as it is read, as a file in memory does; bytes held otherwise may be
    /// dropped, so a range of them is sliced while they are held.
    default boolean holdsAll() {
        return true;
    }

    /// Drops the held bytes once the read is done with the file, so a read of them is a request
    /// again; nothing for a file in memory.
    default void dropHeld() {
    }

    /// Whether `inputFile` holds every byte for as long as it is open ([#holdsAll] or
    /// [InputFile#supportsNonBlockingSlices()]).
    static boolean inMemory(InputFile inputFile) {
        if (inputFile instanceof HeldBytes held) {
            return held.holdsAll();
        }
        return inputFile.supportsNonBlockingSlices();
    }

    /// Whether opening `inputFile` and reading its footer waits for nothing, so that a CPU job may do
    /// both: a built-in file held in memory. A caller's own file declares only its slices to be
    /// free of I/O ([InputFile#supportsNonBlockingSlices()]), and its [InputFile#open()] may fetch the bytes it
    /// then holds.
    static boolean opensInPlace(InputFile inputFile) {
        return inputFile instanceof HeldBytes held && held.holdsAll();
    }

    /// The offset from which `inputFile` holds every byte to its end ([#heldFrom]), `0` for a
    /// caller-supplied [InputFile#supportsNonBlockingSlices()] file, or [Long#MAX_VALUE] for a file that holds none.
    static long heldFrom(InputFile inputFile) {
        if (inputFile instanceof HeldBytes held) {
            return held.heldFrom();
        }
        return inputFile.supportsNonBlockingSlices() ? 0 : Long.MAX_VALUE;
    }

    /// A slice a backend already holds, or `null` if a fetch is needed. Caller-provided
    /// in-memory inputs are read by RangeFetcher so a failed read follows the usual failure path.
    static ByteBuffer slice(InputFile inputFile, long offset, int length) {
        return inputFile instanceof HeldBytes held ? held.sliceHeld(offset, length) : null;
    }

    /// Drops what `inputFile` holds ([#dropHeld]); nothing for a file that holds nothing.
    static void drop(InputFile inputFile) {
        if (inputFile instanceof HeldBytes held) {
            held.dropHeld();
        }
    }
}
