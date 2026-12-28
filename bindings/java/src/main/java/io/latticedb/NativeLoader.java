package io.latticedb;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.UUID;

/**
 * Loads the self-contained native LatticeDB JNI library ({@code lattice_jni}).
 *
 * <p>Resolution order:
 * <ol>
 *   <li>{@code latticedb.native.lib} system property (explicit path to the native library file)</li>
 *   <li>{@code latticedb.native.dir} system property or {@code LATTICE_NATIVE_DIR} environment variable</li>
 *   <li>Bundled classpath resource {@code /META-INF/native/<os>-<arch>/[lib]lattice_jni.<ext>},
 *       extracted atomically into a content-addressed cache directory</li>
 *   <li>Local repository checkout {@code zig-out/lib} or {@code zig-out/bin} (for developer workflows)</li>
 *   <li>{@code java.library.path} via {@link System#loadLibrary(String)}</li>
 * </ol>
 */
final class NativeLoader {
    private static volatile boolean loaded = false;

    private NativeLoader() {
    }

    static synchronized void load() {
        if (loaded) {
            return;
        }

        // 1. Explicit file override
        String explicitFile = System.getProperty("latticedb.native.lib");
        if (explicitFile != null && !explicitFile.isBlank()) {
            Path p = Path.of(explicitFile).toAbsolutePath().normalize();
            System.load(p.toString());
            loaded = true;
            return;
        }

        String os = normalizeOs(System.getProperty("os.name", ""));
        String arch = normalizeArch(System.getProperty("os.arch", ""));
        String libFile = libraryFileName(os);

        // 2. Explicit directory override
        String dir = System.getProperty("latticedb.native.dir");
        if (dir == null || dir.isBlank()) {
            dir = System.getenv("LATTICE_NATIVE_DIR");
        }
        if (dir != null && !dir.isBlank()) {
            Path candidate = Path.of(dir).toAbsolutePath().normalize().resolve(libFile);
            System.load(candidate.toString());
            loaded = true;
            return;
        }

        // 3. Bundled JAR resource (/META-INF/native/<os>-<arch>/<libFile>)
        if (os != null && arch != null) {
            String resourcePath = "/META-INF/native/" + os + "-" + arch + "/" + libFile;
            try (InputStream in = NativeLoader.class.getResourceAsStream(resourcePath)) {
                if (in != null) {
                    Path extracted = extractBundledLibrary(in, os, arch, libFile);
                    System.load(extracted.toAbsolutePath().toString());
                    loaded = true;
                    return;
                }
            } catch (IOException e) {
                throw new UnsatisfiedLinkError(
                        "Failed to extract bundled LatticeDB native library from " + resourcePath + ": " + e.getMessage());
            }
        }

        // 4. Repo-local zig-out fallback (supports `zig build jni && cd bindings/java && mvn test`)
        Path[] devCandidates = new Path[]{
                Path.of("zig-out", "lib", libFile),
                Path.of("zig-out", "bin", libFile),
                Path.of("..", "..", "zig-out", "lib", libFile),
                Path.of("..", "..", "zig-out", "bin", libFile)
        };
        for (Path candidate : devCandidates) {
            if (Files.isRegularFile(candidate)) {
                System.load(candidate.toAbsolutePath().normalize().toString());
                loaded = true;
                return;
            }
        }

        // 5. Standard java.library.path
        System.loadLibrary("lattice_jni");
        loaded = true;
    }

    static String normalizeOs(String rawOs) {
        String s = rawOs.toLowerCase(Locale.ROOT);
        if (s.contains("mac") || s.contains("darwin")) {
            return "macos";
        }
        if (s.contains("win")) {
            return "windows";
        }
        if (s.contains("linux")) {
            return "linux";
        }
        return null;
    }

    static String normalizeArch(String rawArch) {
        String s = rawArch.toLowerCase(Locale.ROOT);
        if (s.equals("aarch64") || s.equals("arm64")) {
            return "aarch64";
        }
        if (s.equals("x86_64") || s.equals("amd64") || s.equals("x64")) {
            return "x86_64";
        }
        return null;
    }

    static String libraryFileName(String normalizedOs) {
        if ("windows".equals(normalizedOs)) {
            return "lattice_jni.dll";
        }
        if ("macos".equals(normalizedOs)) {
            return "liblattice_jni.dylib";
        }
        return "liblattice_jni.so";
    }

    private static Path extractBundledLibrary(InputStream in, String os, String arch, String libFile) throws IOException {
        byte[] bytes = in.readAllBytes();
        String hashPrefix = sha256Prefix(bytes);
        String slotDirName = os + "-" + arch + "-" + hashPrefix;

        IOException lastError = null;
        for (Path baseDir : candidateCacheDirs()) {
            if (baseDir == null) {
                continue;
            }
            try {
                Path slotDir = baseDir.resolve(slotDirName);
                Files.createDirectories(slotDir);
                Path target = slotDir.resolve(libFile);
                if (Files.isRegularFile(target) && Files.size(target) == bytes.length) {
                    return target;
                }
                Path part = slotDir.resolve(libFile + "." + UUID.randomUUID() + ".part");
                try {
                    Files.write(part, bytes);
                    try {
                        Files.move(part, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    } catch (IOException moveErr) {
                        if (Files.isRegularFile(target) && Files.size(target) == bytes.length) {
                            return target;
                        }
                        Files.move(part, target, StandardCopyOption.REPLACE_EXISTING);
                    }
                } finally {
                    try {
                        Files.deleteIfExists(part);
                    } catch (IOException ignored) {
                    }
                }
                target.toFile().setReadable(true);
                target.toFile().setExecutable(true);
                return target;
            } catch (IOException e) {
                lastError = e;
            }
        }
        throw lastError != null ? lastError : new IOException("No writable directory available for JNI extraction");
    }

    private static Path[] candidateCacheDirs() {
        String customTmp = System.getProperty("latticedb.tmpdir");
        Path custom = (customTmp != null && !customTmp.isBlank()) ? Path.of(customTmp) : null;

        Path userCache = null;
        String localAppData = System.getenv("LOCALAPPDATA");
        String xdgCache = System.getenv("XDG_CACHE_HOME");
        String userHome = System.getProperty("user.home");
        if (localAppData != null && !localAppData.isBlank()) {
            userCache = Path.of(localAppData, "latticedb", "jni");
        } else if (xdgCache != null && !xdgCache.isBlank()) {
            userCache = Path.of(xdgCache, "latticedb", "jni");
        } else if (userHome != null && !userHome.isBlank()) {
            userCache = Path.of(userHome, ".cache", "latticedb", "jni");
        }

        String sysTmp = System.getProperty("java.io.tmpdir", "/tmp");
        Path fallbackTmp = Path.of(sysTmp, "latticedb-jni");

        return new Path[]{custom, userCache, fallbackTmp};
    }

    private static String sha256Prefix(byte[] data) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(data);
            return HexFormat.of().formatHex(digest, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            return Integer.toHexString(java.util.Arrays.hashCode(data));
        }
    }
}
