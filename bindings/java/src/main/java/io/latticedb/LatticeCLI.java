package io.latticedb;

/**
 * Embedded {@code lattice} CLI entrypoint ({@code info}, {@code query}, {@code index}, {@code models},
 * {@code embed}, {@code mcp}, {@code studio}, etc.).
 */
public final class LatticeCLI {
    private LatticeCLI() {
    }

    /**
     * Executes the embedded {@code lattice} CLI with {@code args} (excluding {@code argv[0]})
     * and returns its exit code ({@code 0} on success).
     */
    public static int run(String... args) {
        int extra = args == null ? 0 : args.length;
        String[] argv = new String[extra + 1];
        argv[0] = "lattice";
        if (extra > 0) {
            System.arraycopy(args, 0, argv, 1, extra);
        }
        return Native.cliRun(argv);
    }

    public static void main(String[] args) {
        int rc = run(args);
        if (rc != 0) {
            System.exit(rc);
        }
    }
}
