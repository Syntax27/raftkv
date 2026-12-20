package dev.pratham.raftkv.client;

/** The cluster rejected a request (for example, a key that is too long). */
public class KvException extends RuntimeException {

    public KvException(String message) {
        super(message);
    }
}
