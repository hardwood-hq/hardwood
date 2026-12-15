/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.util.Objects;

import uk.ac.manchester.tornado.api.common.TornadoDevice;

/// How a [GpuScan] decodes its columns.
///
/// @param device the device to decode on, `null` for TornadoVM's default device
/// @param decoder where the columns are decoded
public record GpuScanOptions(TornadoDevice device, Decoder decoder) {

    public GpuScanOptions {
        Objects.requireNonNull(decoder, "decoder");
    }

    /// Where a scan decodes its columns.
    public enum Decoder {

        /// On the device, a column the device cannot decode on the host.
        AUTO,

        /// On the host only, as Hardwood's own readers decode them; the values are uploaded to the
        /// device only when a device computation asks for them.
        HOST
    }

    /// TornadoVM's default device, decoding with [Decoder#AUTO].
    public static GpuScanOptions defaults() {
        return new GpuScanOptions(null, Decoder.AUTO);
    }

    /// These options, decoding on `device`.
    public GpuScanOptions withDevice(TornadoDevice device) {
        return new GpuScanOptions(device, decoder);
    }

    /// These options, decoding with `decoder`.
    public GpuScanOptions withDecoder(Decoder decoder) {
        return new GpuScanOptions(device, decoder);
    }
}
