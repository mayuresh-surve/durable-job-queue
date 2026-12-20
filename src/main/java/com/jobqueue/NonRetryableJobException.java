package com.jobqueue;

/**
 * Thrown by a handler for an error that no retry can fix, such as a payload it can never process (design.md §7).
 * The job goes straight to dead instead of using up its remaining attempts.
 */
public class NonRetryableJobException extends RuntimeException {

    public NonRetryableJobException(String message) {
        super(message);
    }

    public NonRetryableJobException(String message, Throwable cause) {
        super(message, cause);
    }
}
