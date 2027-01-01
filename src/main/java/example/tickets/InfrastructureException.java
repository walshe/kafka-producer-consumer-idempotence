package example.tickets;

/** Something the example needs could not be reached or opened at startup. */
public final class InfrastructureException extends RuntimeException {
    public InfrastructureException(String message, Throwable cause) {
        super(message, cause);
    }
}
