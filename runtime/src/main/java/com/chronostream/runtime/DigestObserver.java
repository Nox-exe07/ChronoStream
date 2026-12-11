package com.chronostream.runtime;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * Incrementally hashes emitted NDJSON lines while counting records.
 */
final class DigestObserver implements OutputObserver {

    private final MessageDigest digest;
    private long records;

    DigestObserver() {
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    @Override
    public void record(OutputRecord record) {
        digest.update(record.toJsonLine().getBytes(StandardCharsets.UTF_8));
        digest.update((byte) '\n');
        records++;
    }

    long records() {
        return records;
    }

    String sha256() {
        try {
            MessageDigest copy = (MessageDigest) digest.clone();
            return HexFormat.of().formatHex(copy.digest());
        } catch (CloneNotSupportedException e) {
            throw new IllegalStateException("SHA-256 digest is not cloneable", e);
        }
    }
}
