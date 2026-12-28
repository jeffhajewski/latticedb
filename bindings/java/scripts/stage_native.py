#!/usr/bin/env python3
"""Stage prebuilt self-contained `lattice_jni` binaries into `src/main/resources/META-INF/native/`."""

from __future__ import annotations

import argparse
import platform
import shutil
import sys
from pathlib import Path

TARGET_MAP = {
    "x86_64-linux-gnu": ("linux-x86_64", "liblattice_jni.so"),
    "aarch64-linux-gnu": ("linux-aarch64", "liblattice_jni.so"),
    "x86_64-macos": ("macos-x86_64", "liblattice_jni.dylib"),
    "aarch64-macos": ("macos-aarch64", "liblattice_jni.dylib"),
    "x86_64-windows-gnu": ("windows-x86_64", "lattice_jni.dll"),
    "aarch64-windows-gnu": ("windows-aarch64", "lattice_jni.dll"),
}


def detect_current_target() -> tuple[str, str]:
    sys_name = platform.system().lower()
    machine = platform.machine().lower()

    if "darwin" in sys_name or "mac" in sys_name:
        os_key = "macos"
        lib_name = "liblattice_jni.dylib"
    elif "windows" in sys_name or "mingw" in sys_name or "msys" in sys_name:
        os_key = "windows"
        lib_name = "lattice_jni.dll"
    elif "linux" in sys_name:
        os_key = "linux"
        lib_name = "liblattice_jni.so"
    else:
        raise RuntimeError(f"Unsupported host OS: {platform.system()}")

    if machine in ("aarch64", "arm64"):
        arch_key = "aarch64"
    elif machine in ("x86_64", "amd64", "x64"):
        arch_key = "x86_64"
    else:
        raise RuntimeError(f"Unsupported host architecture: {platform.machine()}")

    return f"{os_key}-{arch_key}", lib_name


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--current", action="store_true", help="Detect host OS/arch automatically")
    group.add_argument("--target", choices=sorted(TARGET_MAP.keys()), help="Explicit Zig target triple")
    parser.add_argument("source_dir", help="Directory containing the built [lib]lattice_jni.{so,dylib,dll}")
    args = parser.parse_args()

    slot, lib_name = detect_current_target() if args.current else TARGET_MAP[args.target]

    src_root = Path(args.source_dir)
    candidates = [
        src_root / lib_name,
        src_root / "lib" / lib_name,
        src_root / "bin" / lib_name,
    ]
    src_file = next((c for c in candidates if c.is_file()), None)
    if src_file is None:
        print(f"error: {lib_name} not found under {src_root}", file=sys.stderr)
        return 1

    java_root = Path(__file__).resolve().parent.parent
    dest_dir = java_root / "src" / "main" / "resources" / "META-INF" / "native" / slot
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest_file = dest_dir / lib_name
    shutil.copy2(src_file, dest_file)
    print(f"Staged {src_file} -> {dest_file} ({dest_file.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
