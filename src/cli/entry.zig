//! Executable entrypoint for the `lattice` CLI binary.

const std = @import("std");
const lattice = @import("lattice");

pub fn main(init: std.process.Init) !u8 {
    return lattice.cli.runWithInit(init);
}
