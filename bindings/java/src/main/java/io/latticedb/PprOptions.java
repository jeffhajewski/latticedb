package io.latticedb;

/**
 * Options for Forward-Push Local Personalized PageRank.
 */
public final class PprOptions {
    private double damping = 0.85;
    private double epsilon = 1e-4;
    private int maxHops = 3;
    private int maxResults = 50;
    private boolean penalizeHubs = false;

    public PprOptions() {}

    public double damping() { return damping; }
    public PprOptions damping(double damping) { this.damping = damping; return this; }

    public double epsilon() { return epsilon; }
    public PprOptions epsilon(double epsilon) { this.epsilon = epsilon; return this; }

    public int maxHops() { return maxHops; }
    public PprOptions maxHops(int maxHops) { this.maxHops = maxHops; return this; }

    public int maxResults() { return maxResults; }
    public PprOptions maxResults(int maxResults) { this.maxResults = maxResults; return this; }

    public boolean penalizeHubs() { return penalizeHubs; }
    public PprOptions penalizeHubs(boolean penalizeHubs) { this.penalizeHubs = penalizeHubs; return this; }
}
