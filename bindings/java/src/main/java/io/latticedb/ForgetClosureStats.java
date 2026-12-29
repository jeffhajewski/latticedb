package io.latticedb;

/**
 * Summary statistics returned by {@link Transaction#forgetClosure}.
 */
public record ForgetClosureStats(long rootsProcessed, long derivedAffected) {
}
