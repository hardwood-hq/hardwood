/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

/// The charge of something a read holds, such as a range's bytes or a file's tail: the bytes the
/// scheduler charged as its job started, whether they count against F, and its readers, the last of
/// which hands it back to the scheduler ([JobScheduler#release(Charge)]). Used under the read's lock.
final class Charge {

    private long bytes;
    /// the bytes of it that count against F, which stay the read's where [#handOver] gives the rest away
    private long ahead;
    private int readers;

    /// Takes `bytes` the scheduler charged as a job started; `ahead` where they count against F.
    void take(long bytes, boolean ahead) {
        this.bytes += bytes;
        if (ahead) {
            this.ahead += bytes;
        }
    }

    /// Moves the bytes it holds to a charge of their own, which outlives what took this one.
    Charge move() {
        Charge moved = new Charge();
        moved.bytes = takeBack();
        moved.ahead = takeBackAhead();
        return moved;
    }

    /// One more reader, before the charge can be returned.
    void reader() {
        readers++;
    }

    /// Hands back what counts against F: returns it, and counts none from then on.
    long takeBackAhead() {
        long returned = ahead;
        ahead = 0;
        return returned;
    }

    /// Hands the bytes back: returns them, and holds none from then on.
    long takeBack() {
        long returned = bytes;
        bytes = 0;
        return returned;
    }

    /// A reader is done; returns whether it was the last, after which the charge is returned.
    ///
    /// @throws IllegalStateException if every reader is done already
    boolean readerDone() {
        if (readers == 0) {
            throw new IllegalStateException("A reader is done with a charge every reader is done with");
        }
        return --readers == 0;
    }
}
