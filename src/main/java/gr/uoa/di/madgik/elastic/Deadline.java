package gr.uoa.di.madgik.elastic;

/** The moment a request must be answered by. */
final class Deadline {

    static final Deadline NONE = new Deadline(false, 0);

    private final boolean limited;
    private final long end;

    private Deadline(boolean limited, long end) {
        this.limited = limited;
        this.end = end;
    }

    /** 0 means no limit. */
    static Deadline inSeconds(int seconds) {
        return seconds == 0 ? NONE : new Deadline(true, System.nanoTime() + seconds * 1_000_000_000L);
    }

    long remainingNanos() {
        return limited ? Math.max(0, end - System.nanoTime()) : Long.MAX_VALUE;
    }
}
