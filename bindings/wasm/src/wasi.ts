/**
 * Full WASI Preview 1 (`wasi_snapshot_preview1`) virtual filesystem host shim
 * and pluggable persistence adapters (Memory, IndexedDB, and Browser OPFS).
 *
 * Enables file-backed LatticeDB databases (`notes.ltdb` + `notes.ltdb-wal` +
 * checkpoints + hot backups) and `:memory:` databases inside pure WebAssembly
 * with zero native dependencies across Browsers, WebWorkers, Node.js, Deno,
 * Bun, and Cloudflare Workers.
 */

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder('utf-8');

// WASI Preview 1 errno values
export const WASI_ESUCCESS = 0;
export const WASI_EACCES = 2;
export const WASI_EBADF = 8;
export const WASI_EEXIST = 20;
export const WASI_EINVAL = 28;
export const WASI_EIO = 29;
export const WASI_EISDIR = 31;
export const WASI_ENOENT = 44;
export const WASI_ENOSYS = 52;
export const WASI_ENOTDIR = 54;
export const WASI_ENOTEMPTY = 55;
export const WASI_EROFS = 69;

// WASI filetypes
const WASI_FILETYPE_CHARACTER_DEVICE = 2;
const WASI_FILETYPE_DIRECTORY = 3;
const WASI_FILETYPE_REGULAR_FILE = 4;

// WASI path_open oflags
const WASI_O_CREAT = 1 << 0;
const WASI_O_DIRECTORY = 1 << 1;
const WASI_O_EXCL = 1 << 2;
const WASI_O_TRUNC = 1 << 3;

// WASI fdflags
const WASI_FDFLAG_APPEND = 1 << 0;

// WASI seek whence
const WASI_WHENCE_SET = 0;
const WASI_WHENCE_CUR = 1;
const WASI_WHENCE_END = 2;

interface VirtualFileRecord {
  data: Uint8Array;
  length: number;
  ino: bigint;
  ctimeNs: bigint;
  mtimeNs: bigint;
  atimeNs: bigint;
}

interface OpenDescriptor {
  kind: 'dir' | 'file';
  path: string;
  position: number;
  flags: number;
  writable: boolean;
  file?: VirtualFileRecord;
}

export interface VirtualFileStat {
  path: string;
  kind: 'dir' | 'file';
  size: number;
  mtimeMs: number;
}

/**
 * Normalize a virtual filesystem path into a canonical relative key (`""` for root).
 */
export function normalizeVfsPath(rawPath: string): string {
  const parts = rawPath.replace(/\\/g, '/').split('/');
  const stack: string[] = [];
  for (const part of parts) {
    if (!part || part === '.') continue;
    if (part === '..') {
      stack.pop();
    } else {
      stack.push(part);
    }
  }
  return stack.join('/');
}

function parentVfsPath(normalizedPath: string): string {
  const idx = normalizedPath.lastIndexOf('/');
  return idx === -1 ? '' : normalizedPath.slice(0, idx);
}

function nowNanoseconds(): bigint {
  return BigInt(Date.now()) * 1_000_000n;
}

/**
 * In-memory POSIX-like virtual filesystem backing WASI `path_*` and `fd_*` syscalls.
 *
 * Supports concurrent file descriptors, positional `pread`/`pwrite` for B+Tree pages
 * and ARIES `-wal` logs, atomic `rename`, `unlink`, truncation, and directory listing.
 */
export class VirtualFileSystem {
  private readonly files = new Map<string, VirtualFileRecord>();
  private readonly dirs = new Set<string>(['']);
  private readonly fds = new Map<number, OpenDescriptor>();
  private nextIno = 10n;
  private nextFd = 5;

  constructor() {
    this.resetPreopens();
  }

  private resetPreopens(): void {
    // fd 3 = "." and fd 4 = "/" so both relative ("notes.ltdb") and absolute ("/notes.ltdb")
    // paths resolve cleanly through Zig's std.Io.Dir and wasi-libc preopen tables.
    this.fds.set(3, { kind: 'dir', path: '', position: 0, flags: 0, writable: true });
    this.fds.set(4, { kind: 'dir', path: '', position: 0, flags: 0, writable: true });
  }

  private ensureParentDirs(normalizedPath: string): void {
    let cur = parentVfsPath(normalizedPath);
    while (cur.length > 0 && !this.dirs.has(cur)) {
      this.dirs.add(cur);
      cur = parentVfsPath(cur);
    }
  }

  /**
   * Check whether a file or directory exists in the virtual filesystem.
   */
  exists(path: string): boolean {
    const norm = normalizeVfsPath(path);
    return this.files.has(norm) || this.dirs.has(norm);
  }

  /**
   * Read a copy of a virtual file's contents, or `null` if it does not exist.
   */
  readFile(path: string): Uint8Array | null {
    const norm = normalizeVfsPath(path);
    const rec = this.files.get(norm);
    if (!rec) return null;
    return rec.data.slice(0, rec.length);
  }

  /**
   * Borrow a zero-copy view of a virtual file's current bytes, or `null` if absent.
   */
  borrowFile(path: string): Uint8Array | null {
    const norm = normalizeVfsPath(path);
    const rec = this.files.get(norm);
    if (!rec) return null;
    return rec.data.subarray(0, rec.length);
  }

  /**
   * Write or replace a virtual file's contents.
   */
  writeFile(path: string, bytes: Uint8Array): void {
    const norm = normalizeVfsPath(path);
    if (!norm) {
      throw new Error('Cannot overwrite root directory in VirtualFileSystem');
    }
    this.ensureParentDirs(norm);
    const now = nowNanoseconds();
    const copy = bytes.slice();
    const existing = this.files.get(norm);
    if (existing) {
      existing.data = copy;
      existing.length = copy.byteLength;
      existing.mtimeNs = now;
      existing.atimeNs = now;
    } else {
      this.files.set(norm, {
        data: copy,
        length: copy.byteLength,
        ino: this.nextIno++,
        ctimeNs: now,
        mtimeNs: now,
        atimeNs: now,
      });
    }
  }

  /**
   * Create a directory (and any missing parent directories).
   */
  mkdir(path: string): void {
    const norm = normalizeVfsPath(path);
    if (!norm) return;
    this.ensureParentDirs(norm);
    this.dirs.add(norm);
  }

  /**
   * Delete a file from the virtual filesystem. Returns `true` if deleted.
   */
  deleteFile(path: string): boolean {
    const norm = normalizeVfsPath(path);
    return this.files.delete(norm);
  }

  /**
   * Atomically rename a file in the virtual filesystem.
   */
  rename(oldPath: string, newPath: string): void {
    const oldNorm = normalizeVfsPath(oldPath);
    const newNorm = normalizeVfsPath(newPath);
    const rec = this.files.get(oldNorm);
    if (!rec) {
      throw new Error(`VirtualFileSystem.rename: source not found: ${oldPath}`);
    }
    this.ensureParentDirs(newNorm);
    rec.mtimeNs = nowNanoseconds();
    this.files.set(newNorm, rec);
    if (oldNorm !== newNorm) {
      this.files.delete(oldNorm);
    }
  }

  /**
   * Return sorted paths of all regular files currently stored in the virtual filesystem.
   */
  listFiles(prefix = ''): string[] {
    const normPrefix = normalizeVfsPath(prefix);
    const out: string[] = [];
    for (const key of this.files.keys()) {
      if (!normPrefix || key === normPrefix || key.startsWith(normPrefix + '/')) {
        out.push(key);
      }
    }
    return out.sort();
  }

  /**
   * Inspect metadata for a file or directory, or `null` if absent.
   */
  stat(path: string): VirtualFileStat | null {
    const norm = normalizeVfsPath(path);
    const file = this.files.get(norm);
    if (file) {
      return {
        path: norm,
        kind: 'file',
        size: file.length,
        mtimeMs: Number(file.mtimeNs / 1_000_000n),
      };
    }
    if (this.dirs.has(norm)) {
      return {
        path: norm,
        kind: 'dir',
        size: 0,
        mtimeMs: Date.now(),
      };
    }
    return null;
  }

  /**
   * Remove all files and non-root directories, resetting open descriptors to preopens.
   */
  clear(): void {
    this.files.clear();
    this.dirs.clear();
    this.dirs.add('');
    this.fds.clear();
    this.resetPreopens();
  }

  /**
   * Internal: resize a file record with amortized O(1) capacity expansion and zero-fill.
   */
  private resizeRecord(rec: VirtualFileRecord, newLength: number): void {
    if (newLength < 0) newLength = 0;
    if (newLength <= rec.length) {
      if (newLength < rec.length) {
        rec.data.fill(0, newLength, rec.length);
      }
      rec.length = newLength;
      rec.mtimeNs = nowNanoseconds();
      return;
    }
    if (newLength > rec.data.byteLength) {
      let nextCap = Math.max(4096, rec.data.byteLength * 2);
      if (nextCap < newLength) nextCap = newLength;
      const grown = new Uint8Array(nextCap);
      grown.set(rec.data.subarray(0, rec.length));
      rec.data = grown;
    } else {
      rec.data.fill(0, rec.length, newLength);
    }
    rec.length = newLength;
    rec.mtimeNs = nowNanoseconds();
  }

  private resolveDirPath(dirfd: number, rawSubpath: string): string | null {
    const dirDesc = this.fds.get(dirfd);
    if (!dirDesc || dirDesc.kind !== 'dir') return null;
    if (rawSubpath.startsWith('/')) {
      return normalizeVfsPath(rawSubpath);
    }
    return dirDesc.path ? normalizeVfsPath(`${dirDesc.path}/${rawSubpath}`) : normalizeVfsPath(rawSubpath);
  }

  private writeFilestat(
    view: DataView,
    ptr: number,
    filetype: number,
    ino: bigint,
    size: number,
    atimeNs: bigint,
    mtimeNs: bigint,
    ctimeNs: bigint
  ): void {
    new Uint8Array(view.buffer, ptr, 64).fill(0);
    view.setBigUint64(ptr + 0, 1n, true); // dev
    view.setBigUint64(ptr + 8, ino, true); // ino
    view.setUint8(ptr + 16, filetype); // filetype
    view.setBigUint64(ptr + 24, 1n, true); // nlink
    view.setBigUint64(ptr + 32, BigInt(size), true); // size
    view.setBigUint64(ptr + 40, atimeNs, true); // atim
    view.setBigUint64(ptr + 48, mtimeNs, true); // mtim
    view.setBigUint64(ptr + 56, ctimeNs, true); // ctim
  }

  /**
   * Build the `wasi_snapshot_preview1` WebAssembly import namespace bound to this VFS.
   */
  createWasiImports(
    getMemory: () => WebAssembly.Memory,
    hooks?: { onStdout?: (text: string) => void; onStderr?: (text: string) => void }
  ): WebAssembly.ModuleImports {
    const vfs = this;

    const readPath = (ptr: number, len: number): string => {
      if (len === 0) return '';
      return textDecoder.decode(new Uint8Array(getMemory().buffer, ptr >>> 0, len >>> 0));
    };

    const readAt = (rec: VirtualFileRecord, offset: number, iovsPtr: number, iovsLen: number): number => {
      const mem = getMemory().buffer;
      const view = new DataView(mem);
      let pos = offset;
      let total = 0;
      for (let i = 0; i < iovsLen; i++) {
        const bufPtr = view.getUint32(iovsPtr + i * 8, true);
        const bufLen = view.getUint32(iovsPtr + i * 8 + 4, true);
        if (bufLen === 0) continue;
        const avail = Math.max(0, rec.length - pos);
        const toCopy = Math.min(bufLen, avail);
        if (toCopy > 0) {
          new Uint8Array(mem, bufPtr, toCopy).set(rec.data.subarray(pos, pos + toCopy));
          pos += toCopy;
          total += toCopy;
        }
        if (toCopy < bufLen) break;
      }
      rec.atimeNs = nowNanoseconds();
      return total;
    };

    const writeAt = (rec: VirtualFileRecord, offset: number, iovsPtr: number, iovsLen: number): number => {
      const mem = getMemory().buffer;
      const view = new DataView(mem);
      let pos = offset;
      let total = 0;
      for (let i = 0; i < iovsLen; i++) {
        const bufPtr = view.getUint32(iovsPtr + i * 8, true);
        const bufLen = view.getUint32(iovsPtr + i * 8 + 4, true);
        if (bufLen === 0) continue;
        const end = pos + bufLen;
        if (end > rec.length) {
          vfs.resizeRecord(rec, end);
        }
        rec.data.set(new Uint8Array(mem, bufPtr, bufLen), pos);
        pos = end;
        total += bufLen;
      }
      rec.mtimeNs = nowNanoseconds();
      return total;
    };

    const base: Record<string, (...args: never[]) => number> = {
      args_sizes_get(argcPtr: number, argvBufSizePtr: number): number {
        const view = new DataView(getMemory().buffer);
        view.setUint32(argcPtr, 0, true);
        view.setUint32(argvBufSizePtr, 0, true);
        return WASI_ESUCCESS;
      },
      args_get(): number {
        return WASI_ESUCCESS;
      },
      environ_sizes_get(countPtr: number, bufSizePtr: number): number {
        const view = new DataView(getMemory().buffer);
        view.setUint32(countPtr, 0, true);
        view.setUint32(bufSizePtr, 0, true);
        return WASI_ESUCCESS;
      },
      environ_get(): number {
        return WASI_ESUCCESS;
      },
      clock_res_get(_clockId: number, resPtr: number): number {
        const view = new DataView(getMemory().buffer);
        view.setBigUint64(resPtr, 1000n, true);
        return WASI_ESUCCESS;
      },
      clock_time_get(clockId: number, _precision: bigint, timePtr: number): number {
        const view = new DataView(getMemory().buffer);
        const ns =
          clockId === 1 && typeof performance !== 'undefined'
            ? BigInt(Math.round(performance.now() * 1e6))
            : BigInt(Date.now()) * 1_000_000n;
        view.setBigUint64(timePtr, ns, true);
        return WASI_ESUCCESS;
      },
      random_get(bufPtr: number, bufLen: number): number {
        const target = new Uint8Array(getMemory().buffer, bufPtr >>> 0, bufLen >>> 0);
        if (typeof globalThis.crypto !== 'undefined' && typeof globalThis.crypto.getRandomValues === 'function') {
          let offset = 0;
          while (offset < target.byteLength) {
            const chunk = Math.min(65536, target.byteLength - offset);
            globalThis.crypto.getRandomValues(target.subarray(offset, offset + chunk));
            offset += chunk;
          }
        } else {
          for (let i = 0; i < target.byteLength; i++) {
            target[i] = (Math.random() * 256) | 0;
          }
        }
        return WASI_ESUCCESS;
      },
      fd_prestat_get(fd: number, prestatPtr: number): number {
        if (fd !== 3 && fd !== 4) return WASI_EBADF;
        const view = new DataView(getMemory().buffer);
        view.setUint8(prestatPtr, 0); // __WASI_PREOPENTYPE_DIR
        view.setUint32(prestatPtr + 4, 1, true); // "." or "/"
        return WASI_ESUCCESS;
      },
      fd_prestat_dir_name(fd: number, pathPtr: number, pathLen: number): number {
        if (fd !== 3 && fd !== 4) return WASI_EBADF;
        if (pathLen < 1) return WASI_EINVAL;
        new Uint8Array(getMemory().buffer, pathPtr >>> 0, 1)[0] = fd === 3 ? 46 : 47; // '.' or '/'
        return WASI_ESUCCESS;
      },
      fd_fdstat_get(fd: number, statPtr: number): number {
        const mem = getMemory().buffer;
        new Uint8Array(mem, statPtr >>> 0, 24).fill(0);
        const view = new DataView(mem);
        if (fd >= 0 && fd <= 2) {
          view.setUint8(statPtr, WASI_FILETYPE_CHARACTER_DEVICE);
          view.setBigUint64(statPtr + 8, 0xffff_ffff_ffff_ffffn, true);
          return WASI_ESUCCESS;
        }
        const desc = vfs.fds.get(fd);
        if (!desc) return WASI_EBADF;
        view.setUint8(
          statPtr,
          desc.kind === 'dir' ? WASI_FILETYPE_DIRECTORY : WASI_FILETYPE_REGULAR_FILE
        );
        view.setUint16(statPtr + 2, desc.flags, true);
        view.setBigUint64(statPtr + 8, 0xffff_ffff_ffff_ffffn, true);
        view.setBigUint64(statPtr + 16, 0xffff_ffff_ffff_ffffn, true);
        return WASI_ESUCCESS;
      },
      fd_fdstat_set_flags(fd: number, flags: number): number {
        const desc = vfs.fds.get(fd);
        if (!desc) return WASI_EBADF;
        desc.flags = flags;
        return WASI_ESUCCESS;
      },
      fd_filestat_get(fd: number, bufPtr: number): number {
        const view = new DataView(getMemory().buffer);
        if (fd >= 0 && fd <= 2) {
          const now = nowNanoseconds();
          vfs.writeFilestat(view, bufPtr, WASI_FILETYPE_CHARACTER_DEVICE, BigInt(fd + 1), 0, now, now, now);
          return WASI_ESUCCESS;
        }
        const desc = vfs.fds.get(fd);
        if (!desc) return WASI_EBADF;
        if (desc.kind === 'dir') {
          const now = nowNanoseconds();
          vfs.writeFilestat(view, bufPtr, WASI_FILETYPE_DIRECTORY, 1n, 0, now, now, now);
          return WASI_ESUCCESS;
        }
        const rec = desc.file!;
        vfs.writeFilestat(
          view,
          bufPtr,
          WASI_FILETYPE_REGULAR_FILE,
          rec.ino,
          rec.length,
          rec.atimeNs,
          rec.mtimeNs,
          rec.ctimeNs
        );
        return WASI_ESUCCESS;
      },
      fd_filestat_set_size(fd: number, size: bigint): number {
        const desc = vfs.fds.get(fd);
        if (!desc || desc.kind !== 'file' || !desc.file) return WASI_EBADF;
        if (!desc.writable) return WASI_EACCES;
        vfs.resizeRecord(desc.file, Number(size));
        return WASI_ESUCCESS;
      },
      fd_filestat_set_times(fd: number, atim: bigint, mtim: bigint, fstFlags: number): number {
        const desc = vfs.fds.get(fd);
        if (!desc) return WASI_EBADF;
        if (desc.file) {
          const now = nowNanoseconds();
          if (fstFlags & 1) desc.file.atimeNs = atim;
          if (fstFlags & 2) desc.file.atimeNs = now;
          if (fstFlags & 4) desc.file.mtimeNs = mtim;
          if (fstFlags & 8) desc.file.mtimeNs = now;
        }
        return WASI_ESUCCESS;
      },
      fd_read(fd: number, iovsPtr: number, iovsLen: number, nreadPtr: number): number {
        const view = new DataView(getMemory().buffer);
        if (fd === 0) {
          view.setUint32(nreadPtr, 0, true);
          return WASI_ESUCCESS;
        }
        const desc = vfs.fds.get(fd);
        if (!desc || desc.kind !== 'file' || !desc.file) return WASI_EBADF;
        const n = readAt(desc.file, desc.position, iovsPtr, iovsLen);
        desc.position += n;
        view.setUint32(nreadPtr, n, true);
        return WASI_ESUCCESS;
      },
      fd_pread(fd: number, iovsPtr: number, iovsLen: number, offset: bigint, nreadPtr: number): number {
        const desc = vfs.fds.get(fd);
        if (!desc || desc.kind !== 'file' || !desc.file) return WASI_EBADF;
        const n = readAt(desc.file, Number(offset), iovsPtr, iovsLen);
        new DataView(getMemory().buffer).setUint32(nreadPtr, n, true);
        return WASI_ESUCCESS;
      },
      fd_write(fd: number, iovsPtr: number, iovsLen: number, nwrittenPtr: number): number {
        const mem = getMemory().buffer;
        const view = new DataView(mem);
        if (fd === 1 || fd === 2) {
          let total = 0;
          const chunks: string[] = [];
          for (let i = 0; i < iovsLen; i++) {
            const ptr = view.getUint32(iovsPtr + i * 8, true);
            const len = view.getUint32(iovsPtr + i * 8 + 4, true);
            if (len > 0) {
              chunks.push(textDecoder.decode(new Uint8Array(mem, ptr, len)));
              total += len;
            }
          }
          if (chunks.length > 0) {
            const text = chunks.join('');
            if (fd === 1) {
              hooks?.onStdout?.(text);
            } else if (hooks?.onStderr) {
              hooks.onStderr(text);
            }
          }
          view.setUint32(nwrittenPtr, total, true);
          return WASI_ESUCCESS;
        }
        const desc = vfs.fds.get(fd);
        if (!desc || desc.kind !== 'file' || !desc.file) return WASI_EBADF;
        if (!desc.writable) return WASI_EACCES;
        if (desc.flags & WASI_FDFLAG_APPEND) {
          desc.position = desc.file.length;
        }
        const n = writeAt(desc.file, desc.position, iovsPtr, iovsLen);
        desc.position += n;
        new DataView(getMemory().buffer).setUint32(nwrittenPtr, n, true);
        return WASI_ESUCCESS;
      },
      fd_pwrite(fd: number, iovsPtr: number, iovsLen: number, offset: bigint, nwrittenPtr: number): number {
        const desc = vfs.fds.get(fd);
        if (!desc || desc.kind !== 'file' || !desc.file) return WASI_EBADF;
        if (!desc.writable) return WASI_EACCES;
        const n = writeAt(desc.file, Number(offset), iovsPtr, iovsLen);
        new DataView(getMemory().buffer).setUint32(nwrittenPtr, n, true);
        return WASI_ESUCCESS;
      },
      fd_seek(fd: number, offset: bigint, whence: number, newOffsetPtr: number): number {
        const desc = vfs.fds.get(fd);
        if (!desc || desc.kind !== 'file' || !desc.file) return WASI_EBADF;
        const delta = Number(offset);
        let nextPos = desc.position;
        if (whence === WASI_WHENCE_SET) {
          nextPos = delta;
        } else if (whence === WASI_WHENCE_CUR) {
          nextPos = desc.position + delta;
        } else if (whence === WASI_WHENCE_END) {
          nextPos = desc.file.length + delta;
        } else {
          return WASI_EINVAL;
        }
        if (nextPos < 0) return WASI_EINVAL;
        desc.position = nextPos;
        new DataView(getMemory().buffer).setBigUint64(newOffsetPtr, BigInt(nextPos), true);
        return WASI_ESUCCESS;
      },
      fd_tell(fd: number, offsetPtr: number): number {
        const desc = vfs.fds.get(fd);
        if (!desc || desc.kind !== 'file') return WASI_EBADF;
        new DataView(getMemory().buffer).setBigUint64(offsetPtr, BigInt(desc.position), true);
        return WASI_ESUCCESS;
      },
      fd_sync(fd: number): number {
        if (fd >= 0 && fd <= 2) return WASI_ESUCCESS;
        return vfs.fds.has(fd) ? WASI_ESUCCESS : WASI_EBADF;
      },
      fd_datasync(fd: number): number {
        if (fd >= 0 && fd <= 2) return WASI_ESUCCESS;
        return vfs.fds.has(fd) ? WASI_ESUCCESS : WASI_EBADF;
      },
      fd_advise(): number {
        return WASI_ESUCCESS;
      },
      fd_allocate(fd: number, offset: bigint, len: bigint): number {
        const desc = vfs.fds.get(fd);
        if (!desc || desc.kind !== 'file' || !desc.file) return WASI_EBADF;
        if (!desc.writable) return WASI_EACCES;
        const needed = Number(offset + len);
        if (needed > desc.file.length) {
          vfs.resizeRecord(desc.file, needed);
        }
        return WASI_ESUCCESS;
      },
      fd_readdir(
        fd: number,
        bufPtr: number,
        bufLen: number,
        cookie: bigint,
        bufusedPtr: number
      ): number {
        const desc = vfs.fds.get(fd);
        if (!desc || desc.kind !== 'dir') return WASI_EBADF;
        const prefix = desc.path ? desc.path + '/' : '';
        const entries: Array<{ name: string; ino: bigint; type: number }> = [];
        const seenDirs = new Set<string>();

        for (const d of vfs.dirs) {
          if (!d || !d.startsWith(prefix)) continue;
          const rest = d.slice(prefix.length);
          if (!rest || rest.includes('/')) continue;
          if (!seenDirs.has(rest)) {
            seenDirs.add(rest);
            entries.push({ name: rest, ino: 2n, type: WASI_FILETYPE_DIRECTORY });
          }
        }
        for (const [fPath, rec] of vfs.files) {
          if (!fPath.startsWith(prefix)) continue;
          const rest = fPath.slice(prefix.length);
          if (!rest) continue;
          const slashIdx = rest.indexOf('/');
          if (slashIdx !== -1) {
            const subDir = rest.slice(0, slashIdx);
            if (!seenDirs.has(subDir)) {
              seenDirs.add(subDir);
              entries.push({ name: subDir, ino: 2n, type: WASI_FILETYPE_DIRECTORY });
            }
          } else {
            entries.push({ name: rest, ino: rec.ino, type: WASI_FILETYPE_REGULAR_FILE });
          }
        }

        const mem = getMemory().buffer;
        const view = new DataView(mem);
        const outBytes = new Uint8Array(mem, bufPtr >>> 0, bufLen >>> 0);
        let written = 0;
        const startIdx = Number(cookie);

        for (let i = startIdx; i < entries.length; i++) {
          const item = entries[i]!;
          const nameBytes = textEncoder.encode(item.name);
          const headerLen = 24;
          if (written + headerLen > bufLen) {
            written = bufLen;
            break;
          }
          view.setBigUint64(bufPtr + written + 0, BigInt(i + 1), true);
          view.setBigUint64(bufPtr + written + 8, item.ino, true);
          view.setUint32(bufPtr + written + 16, nameBytes.byteLength, true);
          view.setUint8(bufPtr + written + 20, item.type);
          written += headerLen;

          const copyNameLen = Math.min(nameBytes.byteLength, bufLen - written);
          outBytes.set(nameBytes.subarray(0, copyNameLen), written);
          written += copyNameLen;
          if (copyNameLen < nameBytes.byteLength) break;
        }

        view.setUint32(bufusedPtr, written, true);
        return WASI_ESUCCESS;
      },
      fd_close(fd: number): number {
        if (fd === 3 || fd === 4) return WASI_ESUCCESS;
        if (!vfs.fds.has(fd)) return WASI_EBADF;
        vfs.fds.delete(fd);
        return WASI_ESUCCESS;
      },
      path_open(
        dirfd: number,
        _dirflags: number,
        pathPtr: number,
        pathLen: number,
        oflags: number,
        fsRightsBase: bigint,
        _fsRightsInheriting: bigint,
        fdflags: number,
        openedFdPtr: number
      ): number {
        const resolved = vfs.resolveDirPath(dirfd, readPath(pathPtr, pathLen));
        if (resolved === null) return WASI_EBADF;

        if (oflags & WASI_O_DIRECTORY) {
          if (!vfs.dirs.has(resolved)) return WASI_ENOENT;
          const fd = vfs.nextFd++;
          vfs.fds.set(fd, {
            kind: 'dir',
            path: resolved,
            position: 0,
            flags: fdflags,
            writable: false,
          });
          new DataView(getMemory().buffer).setUint32(openedFdPtr, fd, true);
          return WASI_ESUCCESS;
        }

        if (vfs.dirs.has(resolved) && !vfs.files.has(resolved) && resolved === '') {
          const fd = vfs.nextFd++;
          vfs.fds.set(fd, { kind: 'dir', path: '', position: 0, flags: fdflags, writable: false });
          new DataView(getMemory().buffer).setUint32(openedFdPtr, fd, true);
          return WASI_ESUCCESS;
        }

        if (vfs.dirs.has(resolved) && !vfs.files.has(resolved)) {
          return WASI_EISDIR;
        }

        // RIGHT_FD_WRITE (bit 6 = 64n) or RIGHT_FD_FILESTAT_SET_SIZE (bit 18 = 262144n)
        const wantsWrite =
          (fsRightsBase & ((1n << 6n) | (1n << 18n))) !== 0n ||
          (oflags & (WASI_O_CREAT | WASI_O_TRUNC)) !== 0;

        let rec = vfs.files.get(resolved);
        if (!rec) {
          if (!(oflags & WASI_O_CREAT)) return WASI_ENOENT;
          vfs.ensureParentDirs(resolved);
          const now = nowNanoseconds();
          rec = {
            data: new Uint8Array(0),
            length: 0,
            ino: vfs.nextIno++,
            ctimeNs: now,
            mtimeNs: now,
            atimeNs: now,
          };
          vfs.files.set(resolved, rec);
        } else {
          if (oflags & WASI_O_EXCL) return WASI_EEXIST;
          if (oflags & WASI_O_TRUNC) {
            if (!wantsWrite) return WASI_EACCES;
            vfs.resizeRecord(rec, 0);
          }
        }

        const fd = vfs.nextFd++;
        vfs.fds.set(fd, {
          kind: 'file',
          path: resolved,
          position: fdflags & WASI_FDFLAG_APPEND ? rec.length : 0,
          flags: fdflags,
          writable: wantsWrite,
          file: rec,
        });
        new DataView(getMemory().buffer).setUint32(openedFdPtr, fd, true);
        return WASI_ESUCCESS;
      },
      path_filestat_get(
        dirfd: number,
        _flags: number,
        pathPtr: number,
        pathLen: number,
        bufPtr: number
      ): number {
        const resolved = vfs.resolveDirPath(dirfd, readPath(pathPtr, pathLen));
        if (resolved === null) return WASI_EBADF;
        const view = new DataView(getMemory().buffer);
        const rec = vfs.files.get(resolved);
        if (rec) {
          vfs.writeFilestat(
            view,
            bufPtr,
            WASI_FILETYPE_REGULAR_FILE,
            rec.ino,
            rec.length,
            rec.atimeNs,
            rec.mtimeNs,
            rec.ctimeNs
          );
          return WASI_ESUCCESS;
        }
        if (vfs.dirs.has(resolved)) {
          const now = nowNanoseconds();
          vfs.writeFilestat(view, bufPtr, WASI_FILETYPE_DIRECTORY, 1n, 0, now, now, now);
          return WASI_ESUCCESS;
        }
        return WASI_ENOENT;
      },
      path_filestat_set_times(): number {
        return WASI_ESUCCESS;
      },
      path_create_directory(dirfd: number, pathPtr: number, pathLen: number): number {
        const resolved = vfs.resolveDirPath(dirfd, readPath(pathPtr, pathLen));
        if (resolved === null) return WASI_EBADF;
        if (vfs.files.has(resolved) || (resolved !== '' && vfs.dirs.has(resolved))) {
          return WASI_EEXIST;
        }
        vfs.mkdir(resolved);
        return WASI_ESUCCESS;
      },
      path_remove_directory(dirfd: number, pathPtr: number, pathLen: number): number {
        const resolved = vfs.resolveDirPath(dirfd, readPath(pathPtr, pathLen));
        if (resolved === null) return WASI_EBADF;
        if (!resolved || !vfs.dirs.has(resolved)) return WASI_ENOENT;
        const prefix = resolved + '/';
        for (const f of vfs.files.keys()) {
          if (f.startsWith(prefix)) return WASI_ENOTEMPTY;
        }
        for (const d of vfs.dirs) {
          if (d.startsWith(prefix)) return WASI_ENOTEMPTY;
        }
        vfs.dirs.delete(resolved);
        return WASI_ESUCCESS;
      },
      path_unlink_file(dirfd: number, pathPtr: number, pathLen: number): number {
        const resolved = vfs.resolveDirPath(dirfd, readPath(pathPtr, pathLen));
        if (resolved === null) return WASI_EBADF;
        if (vfs.dirs.has(resolved) && !vfs.files.has(resolved)) return WASI_EISDIR;
        if (!vfs.files.has(resolved)) return WASI_ENOENT;
        vfs.files.delete(resolved);
        return WASI_ESUCCESS;
      },
      path_rename(
        oldDirFd: number,
        oldPathPtr: number,
        oldPathLen: number,
        newDirFd: number,
        newPathPtr: number,
        newPathLen: number
      ): number {
        const oldResolved = vfs.resolveDirPath(oldDirFd, readPath(oldPathPtr, oldPathLen));
        const newResolved = vfs.resolveDirPath(newDirFd, readPath(newPathPtr, newPathLen));
        if (oldResolved === null || newResolved === null) return WASI_EBADF;
        const rec = vfs.files.get(oldResolved);
        if (!rec) return WASI_ENOENT;
        vfs.ensureParentDirs(newResolved);
        rec.mtimeNs = nowNanoseconds();
        vfs.files.set(newResolved, rec);
        if (oldResolved !== newResolved) {
          vfs.files.delete(oldResolved);
        }
        return WASI_ESUCCESS;
      },
      path_link(): number {
        return WASI_ENOSYS;
      },
      path_symlink(): number {
        return WASI_ENOSYS;
      },
      path_readlink(): number {
        return WASI_ENOSYS;
      },
      poll_oneoff(_inPtr: number, _outPtr: number, _nsubscriptions: number, neventsPtr: number): number {
        new DataView(getMemory().buffer).setUint32(neventsPtr, 0, true);
        return WASI_ESUCCESS;
      },
      sched_yield(): number {
        return WASI_ESUCCESS;
      },
      proc_exit(code: number): number {
        throw new Error(`lattice.wasm terminated via proc_exit(${code})`);
      },
    };

    return new Proxy(base, {
      get(target, prop: string) {
        if (prop in target) {
          return target[prop];
        }
        return () => WASI_ENOSYS;
      },
    }) as unknown as WebAssembly.ModuleImports;
  }
}

// ============================================================================
// Pluggable Persistence Adapters (Memory, IndexedDB, Browser OPFS)
// ============================================================================

/**
 * Pluggable persistence backend for storing `.ltdb` database files across
 * browser reloads, WebWorkers, or serverless edge invocations.
 */
export interface StorageAdapter {
  readonly name: string;
  read(key: string): Promise<Uint8Array | null>;
  write(key: string, data: Uint8Array): Promise<void>;
  delete(key: string): Promise<void>;
  exists?(key: string): Promise<boolean>;
  keys?(): Promise<string[]>;
}

/**
 * Ephemeral / testable in-memory `StorageAdapter` that isolates cloned `.ltdb` snapshots.
 */
export class MemoryStorageAdapter implements StorageAdapter {
  readonly name = 'memory';
  private readonly store = new Map<string, Uint8Array>();

  constructor(initialFiles?: Record<string, Uint8Array>) {
    if (initialFiles) {
      for (const [k, v] of Object.entries(initialFiles)) {
        this.store.set(normalizeVfsPath(k), v.slice());
      }
    }
  }

  async read(key: string): Promise<Uint8Array | null> {
    const found = this.store.get(normalizeVfsPath(key));
    return found ? found.slice() : null;
  }

  async write(key: string, data: Uint8Array): Promise<void> {
    this.store.set(normalizeVfsPath(key), data.slice());
  }

  async delete(key: string): Promise<void> {
    this.store.delete(normalizeVfsPath(key));
  }

  async exists(key: string): Promise<boolean> {
    return this.store.has(normalizeVfsPath(key));
  }

  async keys(): Promise<string[]> {
    return Array.from(this.store.keys()).sort();
  }

  clear(): void {
    this.store.clear();
  }
}

export interface IndexedDBStorageOptions {
  /** IndexedDB database name (default: `'latticedb_wasm'`). */
  dbName?: string;
  /** Object store name (default: `'databases'`). */
  storeName?: string;
  /** Optional custom `IDBFactory` (defaults to `globalThis.indexedDB`). */
  indexedDB?: IDBFactory;
}

/**
 * Browser & WebWorker persistence adapter backed by IndexedDB.
 */
export class IndexedDBStorageAdapter implements StorageAdapter {
  readonly name = 'indexeddb';
  private readonly dbName: string;
  private readonly storeName: string;
  private readonly idbFactory: IDBFactory | undefined;

  constructor(options: IndexedDBStorageOptions = {}) {
    this.dbName = options.dbName ?? 'latticedb_wasm';
    this.storeName = options.storeName ?? 'databases';
    this.idbFactory =
      options.indexedDB ?? (typeof globalThis.indexedDB !== 'undefined' ? globalThis.indexedDB : undefined);
  }

  static isSupported(): boolean {
    return typeof globalThis.indexedDB !== 'undefined';
  }

  private openDb(): Promise<IDBDatabase> {
    const factory = this.idbFactory;
    if (!factory) {
      return Promise.reject(new Error('IndexedDB is not available in this runtime'));
    }
    const storeName = this.storeName;
    return new Promise((resolve, reject) => {
      const req = factory.open(this.dbName, 1);
      req.onupgradeneeded = () => {
        const db = req.result;
        if (!db.objectStoreNames.contains(storeName)) {
          db.createObjectStore(storeName);
        }
      };
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error ?? new Error('Failed to open IndexedDB'));
    });
  }

  async read(key: string): Promise<Uint8Array | null> {
    const norm = normalizeVfsPath(key);
    const db = await this.openDb();
    try {
      return await new Promise<Uint8Array | null>((resolve, reject) => {
        const tx = db.transaction(this.storeName, 'readonly');
        const req = tx.objectStore(this.storeName).get(norm);
        req.onsuccess = () => {
          const val = req.result as unknown;
          if (!val) {
            resolve(null);
            return;
          }
          if (val instanceof Uint8Array) {
            resolve(val.slice());
            return;
          }
          if (val instanceof ArrayBuffer) {
            resolve(new Uint8Array(val.slice(0)));
            return;
          }
          if (typeof val === 'object' && val !== null && 'bytes' in val) {
            const inner = (val as { bytes: Uint8Array | ArrayBuffer }).bytes;
            resolve(inner instanceof Uint8Array ? inner.slice() : new Uint8Array(inner));
            return;
          }
          resolve(null);
        };
        req.onerror = () => reject(req.error ?? new Error(`IndexedDB read failed for ${norm}`));
      });
    } finally {
      db.close();
    }
  }

  async write(key: string, data: Uint8Array): Promise<void> {
    const norm = normalizeVfsPath(key);
    const copy = data.slice();
    const db = await this.openDb();
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction(this.storeName, 'readwrite');
        tx.objectStore(this.storeName).put(copy, norm);
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error ?? new Error(`IndexedDB write failed for ${norm}`));
        tx.onabort = () => reject(tx.error ?? new Error(`IndexedDB write aborted for ${norm}`));
      });
    } finally {
      db.close();
    }
  }

  async delete(key: string): Promise<void> {
    const norm = normalizeVfsPath(key);
    const db = await this.openDb();
    try {
      await new Promise<void>((resolve, reject) => {
        const tx = db.transaction(this.storeName, 'readwrite');
        tx.objectStore(this.storeName).delete(norm);
        tx.oncomplete = () => resolve();
        tx.onerror = () => reject(tx.error ?? new Error(`IndexedDB delete failed for ${norm}`));
      });
    } finally {
      db.close();
    }
  }

  async exists(key: string): Promise<boolean> {
    const norm = normalizeVfsPath(key);
    const db = await this.openDb();
    try {
      return await new Promise<boolean>((resolve, reject) => {
        const tx = db.transaction(this.storeName, 'readonly');
        const req = tx.objectStore(this.storeName).count(norm);
        req.onsuccess = () => resolve((req.result ?? 0) > 0);
        req.onerror = () => reject(req.error ?? new Error(`IndexedDB count failed for ${norm}`));
      });
    } finally {
      db.close();
    }
  }

  async keys(): Promise<string[]> {
    const db = await this.openDb();
    try {
      return await new Promise<string[]>((resolve, reject) => {
        const tx = db.transaction(this.storeName, 'readonly');
        const req = tx.objectStore(this.storeName).getAllKeys();
        req.onsuccess = () => resolve((req.result ?? []).map((k) => String(k)).sort());
        req.onerror = () => reject(req.error ?? new Error('IndexedDB getAllKeys failed'));
      });
    } finally {
      db.close();
    }
  }
}

// Structural OPFS handle interfaces for cross-runtime compatibility (Main Thread & WebWorker)
interface OpfsWritableStream {
  write(data: Uint8Array): Promise<void>;
  close(): Promise<void>;
}

interface OpfsSyncAccessHandle {
  truncate(newSize: number): void;
  write(buffer: Uint8Array, options?: { at?: number }): number;
  flush(): void;
  close(): void;
}

export interface OpfsFileHandleLike {
  getFile(): Promise<{ arrayBuffer(): Promise<ArrayBuffer>; size: number }>;
  createWritable?(): Promise<OpfsWritableStream>;
  createSyncAccessHandle?(): Promise<OpfsSyncAccessHandle>;
}

export interface OpfsDirectoryHandleLike {
  getDirectoryHandle(name: string, options?: { create?: boolean }): Promise<OpfsDirectoryHandleLike>;
  getFileHandle(name: string, options?: { create?: boolean }): Promise<OpfsFileHandleLike>;
  removeEntry(name: string, options?: { recursive?: boolean }): Promise<void>;
}

export interface OpfsStorageOptions {
  /** Optional subdirectory inside Origin Private File System (default: `'latticedb'`). */
  directory?: string;
  /** Optional custom root directory provider (defaults to `navigator.storage.getDirectory()`). */
  getDirectory?: () => Promise<OpfsDirectoryHandleLike>;
}

/**
 * High-performance Browser & WebWorker persistence adapter backed by the
 * Origin Private File System (`navigator.storage.getDirectory()`).
 *
 * Uses atomic `createWritable()` swaps on the main thread and automatically falls
 * back to `createSyncAccessHandle()` inside dedicated WebWorkers when needed.
 */
export class OpfsStorageAdapter implements StorageAdapter {
  readonly name = 'opfs';
  private readonly baseDirectory: string;
  private readonly getDirectoryFn: (() => Promise<OpfsDirectoryHandleLike>) | undefined;

  constructor(options: OpfsStorageOptions = {}) {
    this.baseDirectory = normalizeVfsPath(options.directory ?? 'latticedb');
    if (options.getDirectory) {
      this.getDirectoryFn = options.getDirectory;
    } else if (
      typeof globalThis.navigator !== 'undefined' &&
      globalThis.navigator.storage &&
      typeof globalThis.navigator.storage.getDirectory === 'function'
    ) {
      this.getDirectoryFn = () =>
        globalThis.navigator.storage.getDirectory() as unknown as Promise<OpfsDirectoryHandleLike>;
    } else {
      this.getDirectoryFn = undefined;
    }
  }

  static isSupported(): boolean {
    return (
      typeof globalThis.navigator !== 'undefined' &&
      Boolean(globalThis.navigator.storage) &&
      typeof globalThis.navigator.storage.getDirectory === 'function'
    );
  }

  private async resolveParentAndLeaf(
    key: string,
    createDirs: boolean
  ): Promise<{ dir: OpfsDirectoryHandleLike; fileName: string }> {
    if (!this.getDirectoryFn) {
      throw new Error('Origin Private File System (OPFS) is not available in this runtime');
    }
    const fullPath = this.baseDirectory
      ? normalizeVfsPath(`${this.baseDirectory}/${key}`)
      : normalizeVfsPath(key);
    const segments = fullPath.split('/').filter(Boolean);
    if (segments.length === 0) {
      throw new Error('OPFS storage key must not be empty');
    }

    let currentDir = await this.getDirectoryFn();
    for (let i = 0; i < segments.length - 1; i++) {
      currentDir = await currentDir.getDirectoryHandle(segments[i]!, { create: createDirs });
    }
    return { dir: currentDir, fileName: segments[segments.length - 1]! };
  }

  async read(key: string): Promise<Uint8Array | null> {
    try {
      const { dir, fileName } = await this.resolveParentAndLeaf(key, false);
      const fh = await dir.getFileHandle(fileName, { create: false });
      const file = await fh.getFile();
      if (file.size === 0) return new Uint8Array(0);
      return new Uint8Array(await file.arrayBuffer());
    } catch (err) {
      if (isNotFoundDomError(err)) return null;
      throw err;
    }
  }

  async write(key: string, data: Uint8Array): Promise<void> {
    const { dir, fileName } = await this.resolveParentAndLeaf(key, true);
    const fh = await dir.getFileHandle(fileName, { create: true });
    if (typeof fh.createWritable === 'function') {
      const writable = await fh.createWritable();
      await writable.write(data);
      await writable.close();
      return;
    }
    if (typeof fh.createSyncAccessHandle === 'function') {
      const syncHandle = await fh.createSyncAccessHandle();
      try {
        syncHandle.truncate(0);
        syncHandle.write(data, { at: 0 });
        syncHandle.flush();
      } finally {
        syncHandle.close();
      }
      return;
    }
    throw new Error('OPFS FileSystemFileHandle supports neither createWritable nor createSyncAccessHandle');
  }

  async delete(key: string): Promise<void> {
    try {
      const { dir, fileName } = await this.resolveParentAndLeaf(key, false);
      await dir.removeEntry(fileName);
    } catch (err) {
      if (!isNotFoundDomError(err)) throw err;
    }
  }

  async exists(key: string): Promise<boolean> {
    try {
      const { dir, fileName } = await this.resolveParentAndLeaf(key, false);
      await dir.getFileHandle(fileName, { create: false });
      return true;
    } catch (err) {
      if (isNotFoundDomError(err)) return false;
      throw err;
    }
  }
}

function isNotFoundDomError(err: unknown): boolean {
  if (!err || typeof err !== 'object') return false;
  const name = 'name' in err ? String((err as { name: unknown }).name) : '';
  const code = 'code' in err ? String((err as { code: unknown }).code) : '';
  return name === 'NotFoundError' || code === 'ENOENT';
}
