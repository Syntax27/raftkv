package dev.pratham.raftkv.client;

/**
 * The client gave up before getting an answer. A write may or may not have been applied; reading
 * the key is the only way to find out.
 */
public class IndeterminateException extends KvException {

    public IndeterminateException(String message) {
        super(message);
    }
}
