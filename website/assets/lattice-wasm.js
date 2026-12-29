/**
 * LatticeDB WebAssembly Runtime (Browser, OPFS/IndexedDB, Cloudflare Workers & Node.js)
 *
 * Zero-dependency ES module wrapper around `lattice.wasm` (`wasm32-wasi` + SIMD128).
 */

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder('utf-8');

const WASI_ESUCCESS = 0;
const WASI_EBADF = 8;
const WASI_ENOSYS = 52;

function createWasiImports(getMemory) {
  return {
    args_sizes_get(argcPtr, argvBufSizePtr) {
      const view = new DataView(getMemory().buffer);
      view.setUint32(argcPtr, 0, true);
      view.setUint32(argvBufSizePtr, 0, true);
      return WASI_ESUCCESS;
    },
    args_get() {
      return WASI_ESUCCESS;
    },
    environ_sizes_get(countPtr, bufSizePtr) {
      const view = new DataView(getMemory().buffer);
      view.setUint32(countPtr, 0, true);
      view.setUint32(bufSizePtr, 0, true);
      return WASI_ESUCCESS;
    },
    environ_get() {
      return WASI_ESUCCESS;
    },
    clock_res_get(_clockId, resPtr) {
      const view = new DataView(getMemory().buffer);
      view.setBigUint64(resPtr, 1000n, true);
      return WASI_ESUCCESS;
    },
    clock_time_get(clockId, _precision, timePtr) {
      const view = new DataView(getMemory().buffer);
      const ns =
        clockId === 1 && typeof performance !== 'undefined'
          ? BigInt(Math.round(performance.now() * 1e6))
          : BigInt(Date.now()) * 1000000n;
      view.setBigUint64(timePtr, ns, true);
      return WASI_ESUCCESS;
    },
    random_get(bufPtr, bufLen) {
      const bytes = new Uint8Array(getMemory().buffer, bufPtr, bufLen);
      if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') {
        let offset = 0;
        while (offset < bufLen) {
          const chunk = Math.min(65536, bufLen - offset);
          crypto.getRandomValues(bytes.subarray(offset, offset + chunk));
          offset += chunk;
        }
      } else {
        for (let i = 0; i < bufLen; i++) {
          bytes[i] = (Math.random() * 256) | 0;
        }
      }
      return WASI_ESUCCESS;
    },
    fd_write(fd, iovsPtr, iovsLen, nwrittenPtr) {
      const mem = getMemory().buffer;
      const view = new DataView(mem);
      let total = 0;
      const chunks = [];
      for (let i = 0; i < iovsLen; i++) {
        const ptr = view.getUint32(iovsPtr + i * 8, true);
        const len = view.getUint32(iovsPtr + i * 8 + 4, true);
        if (len > 0) {
          chunks.push(textDecoder.decode(new Uint8Array(mem, ptr, len)));
          total += len;
        }
      }
      if ((fd === 1 || fd === 2) && chunks.length > 0) {
        const msg = chunks.join('');
        if (fd === 2) console.warn('[lattice.wasm]', msg);
      }
      view.setUint32(nwrittenPtr, total, true);
      return WASI_ESUCCESS;
    },
    fd_read(_fd, _iovsPtr, _iovsLen, nreadPtr) {
      new DataView(getMemory().buffer).setUint32(nreadPtr, 0, true);
      return WASI_ESUCCESS;
    },
    fd_pread(_fd, _iovsPtr, _iovsLen, _offset, nreadPtr) {
      new DataView(getMemory().buffer).setUint32(nreadPtr, 0, true);
      return WASI_EBADF;
    },
    fd_pwrite(_fd, _iovsPtr, _iovsLen, _offset, nwrittenPtr) {
      new DataView(getMemory().buffer).setUint32(nwrittenPtr, 0, true);
      return WASI_EBADF;
    },
    fd_close() {
      return WASI_ESUCCESS;
    },
    fd_seek(_fd, _offset, _whence, newOffsetPtr) {
      new DataView(getMemory().buffer).setBigUint64(newOffsetPtr, 0n, true);
      return WASI_EBADF;
    },
    fd_tell(_fd, offsetPtr) {
      new DataView(getMemory().buffer).setBigUint64(offsetPtr, 0n, true);
      return WASI_EBADF;
    },
    fd_sync() {
      return WASI_ESUCCESS;
    },
    fd_datasync() {
      return WASI_ESUCCESS;
    },
    fd_fdstat_get(fd, statPtr) {
      if (fd > 2) return WASI_EBADF;
      const bytes = new Uint8Array(getMemory().buffer, statPtr, 24);
      bytes.fill(0);
      bytes[0] = 2; // character_device
      return WASI_ESUCCESS;
    },
    fd_fdstat_set_flags() {
      return WASI_ESUCCESS;
    },
    fd_filestat_get() {
      return WASI_EBADF;
    },
    fd_filestat_set_size() {
      return WASI_EBADF;
    },
    fd_filestat_set_times() {
      return WASI_EBADF;
    },
    fd_prestat_get() {
      return WASI_EBADF;
    },
    fd_prestat_dir_name() {
      return WASI_EBADF;
    },
    fd_readdir() {
      return WASI_EBADF;
    },
    fd_advise() {
      return WASI_ESUCCESS;
    },
    fd_allocate() {
      return WASI_EBADF;
    },
    path_open() {
      return WASI_EBADF;
    },
    path_create_directory() {
      return WASI_EBADF;
    },
    path_remove_directory() {
      return WASI_EBADF;
    },
    path_unlink_file() {
      return WASI_EBADF;
    },
    path_rename() {
      return WASI_EBADF;
    },
    path_filestat_get() {
      return WASI_EBADF;
    },
    path_filestat_set_times() {
      return WASI_EBADF;
    },
    path_link() {
      return WASI_EBADF;
    },
    path_readlink() {
      return WASI_EBADF;
    },
    path_symlink() {
      return WASI_EBADF;
    },
    poll_oneoff(_inPtr, _outPtr, _nsubscriptions, neventsPtr) {
      new DataView(getMemory().buffer).setUint32(neventsPtr, 0, true);
      return WASI_ESUCCESS;
    },
    sched_yield() {
      return WASI_ESUCCESS;
    },
    proc_exit(code) {
      throw new Error(`lattice.wasm exited with status ${code}`);
    },
    sock_accept() {
      return WASI_ENOSYS;
    },
    sock_recv() {
      return WASI_ENOSYS;
    },
    sock_send() {
      return WASI_ENOSYS;
    },
    sock_shutdown() {
      return WASI_ENOSYS;
    },
  };
}

export class LatticeWasmEngine {
  constructor(instance) {
    this.instance = instance;
    this.exports = instance.exports;
    if (typeof this.exports._initialize === 'function') {
      this.exports._initialize();
    }
  }

  static async load(source = './assets/lattice.wasm') {
    let memoryRef = null;
    const baseWasi = createWasiImports(() => memoryRef);
    // Proxy guarantees any future WASI preview1 symbol returns ENOSYS cleanly rather than LinkError.
    const wasiProxy = new Proxy(baseWasi, {
      get(target, prop) {
        if (prop in target) return target[prop];
        return () => WASI_ENOSYS;
      },
    });
    const imports = { wasi_snapshot_preview1: wasiProxy };

    let instantiated;
    if (source instanceof Uint8Array || source instanceof ArrayBuffer) {
      instantiated = await WebAssembly.instantiate(source, imports);
    } else {
      const resp = typeof source === 'string' ? await fetch(source) : source;
      if (!resp.ok) {
        throw new Error(`Failed to fetch ${resp.url || source}: HTTP ${resp.status}`);
      }
      if (typeof WebAssembly.instantiateStreaming === 'function') {
        try {
          instantiated = await WebAssembly.instantiateStreaming(resp.clone(), imports);
        } catch {
          const buf = await resp.arrayBuffer();
          instantiated = await WebAssembly.instantiate(buf, imports);
        }
      } else {
        const buf = await resp.arrayBuffer();
        instantiated = await WebAssembly.instantiate(buf, imports);
      }
    }

    const instance = instantiated.instance || instantiated;
    memoryRef = instance.exports.memory;
    return new LatticeWasmEngine(instance);
  }

  get memory() {
    return this.exports.memory;
  }

  readCString(ptr) {
    if (!ptr) return '';
    const u8 = new Uint8Array(this.memory.buffer);
    let end = ptr >>> 0;
    while (end < u8.length && u8[end] !== 0) end++;
    return textDecoder.decode(u8.subarray(ptr >>> 0, end));
  }

  allocBytes(uint8) {
    if (uint8.byteLength === 0) return { ptr: 0, len: 0 };
    const ptr = this.exports.lattice_wasm_alloc(uint8.byteLength) >>> 0;
    if (!ptr) throw new Error('Out of WASM linear memory');
    new Uint8Array(this.memory.buffer, ptr, uint8.byteLength).set(uint8);
    return { ptr, len: uint8.byteLength };
  }

  allocCString(str) {
    const encoded = textEncoder.encode(str + '\0');
    const { ptr, len } = this.allocBytes(encoded);
    return { ptr, len, strLen: encoded.byteLength - 1 };
  }

  freeBytes(ptr, len) {
    if (ptr && len > 0) {
      this.exports.lattice_wasm_free(ptr, len);
    }
  }

  allocScratchPair() {
    const ptr = this.exports.lattice_wasm_alloc(8) >>> 0;
    if (!ptr) throw new Error('Out of WASM linear memory');
    new Uint8Array(this.memory.buffer, ptr, 8).fill(0);
    return ptr;
  }

  readOwnedSliceJson(outPairPtr) {
    const view = new DataView(this.memory.buffer);
    const dataPtr = view.getUint32(outPairPtr, true);
    const dataLen = view.getUint32(outPairPtr + 4, true);
    if (!dataPtr || dataLen === 0) return null;
    try {
      const jsonStr = textDecoder.decode(new Uint8Array(this.memory.buffer, dataPtr, dataLen));
      return JSON.parse(jsonStr);
    } finally {
      this.freeBytes(dataPtr, dataLen);
    }
  }

  checkError(code) {
    if (code === 0) return;
    const msgPtr = this.exports.lattice_error_message(code);
    const msg = this.readCString(msgPtr) || `Lattice error ${code}`;
    const err = new Error(msg);
    err.code = code;
    throw err;
  }

  version() {
    return this.readCString(this.exports.lattice_version());
  }

  openMemory({
    enableVectors = true,
    vectorDimensions = 64,
    cacheSizeMb = null,
    enableWal = true,
    syncMode = 0,
    fullFsync = 0,
    vectorMetric = 0,
    vectorM = 0,
    vectorEfConstruction = 0,
    changefeedRetention = 0,
  } = {}) {
    const usesV5 =
      typeof this.exports.lattice_open_v5 === 'function' &&
      (cacheSizeMb !== null ||
        enableWal !== true ||
        syncMode !== 0 ||
        fullFsync !== 0 ||
        vectorMetric !== 0 ||
        vectorM !== 0 ||
        vectorEfConstruction !== 0 ||
        changefeedRetention !== 0);

    if (usesV5) {
      const optsPtr = this.exports.lattice_wasm_alloc(40) >>> 0;
      const outDbPtr = this.exports.lattice_wasm_alloc(8) >>> 0;
      const path = this.allocCString(':memory:');
      if (!optsPtr || !outDbPtr) {
        if (optsPtr) this.exports.lattice_wasm_free(optsPtr, 40);
        if (outDbPtr) this.exports.lattice_wasm_free(outDbPtr, 8);
        this.freeBytes(path.ptr, path.len);
        throw new Error('Out of WASM linear memory');
      }
      try {
        new Uint8Array(this.memory.buffer, optsPtr, 40).fill(0);
        const dv = new DataView(this.memory.buffer, optsPtr, 40);
        dv.setUint32(0, 40, true); // sizeof(lattice_open_options_v5) on wasm32
        dv.setUint8(4, 1); // create = true
        dv.setUint8(5, 0); // read_only = false
        dv.setUint32(8, cacheSizeMb ?? 32, true);
        dv.setUint32(12, 4096, true);
        dv.setUint8(16, enableVectors ? 1 : 0);
        dv.setUint16(18, vectorDimensions || 64, true);
        dv.setUint8(20, enableWal ? 1 : 0);
        dv.setUint8(21, 0); // enable_adjacency_cache
        dv.setUint8(22, 0); // lock = false for :memory:
        dv.setUint8(23, syncMode);
        dv.setUint8(24, fullFsync);
        dv.setUint8(25, vectorMetric);
        dv.setUint16(26, vectorM, true);
        dv.setUint16(28, vectorEfConstruction, true);
        dv.setUint8(30, changefeedRetention);
        const rc = this.exports.lattice_open_v5(path.ptr, optsPtr, outDbPtr);
        this.checkError(rc);
        const handle = new DataView(this.memory.buffer).getUint32(outDbPtr, true);
        if (!handle) throw new Error('Failed to open in-memory LatticeDB instance');
        return new LatticeWasmDB(this, handle, { enableVectors, vectorDimensions });
      } finally {
        this.freeBytes(path.ptr, path.len);
        this.exports.lattice_wasm_free(outDbPtr, 8);
        this.exports.lattice_wasm_free(optsPtr, 40);
      }
    }

    const handle = this.exports.lattice_wasm_open_memory(
      enableVectors ? 1 : 0,
      vectorDimensions
    ) >>> 0;
    if (!handle) throw new Error('Failed to open in-memory LatticeDB instance');
    return new LatticeWasmDB(this, handle, { enableVectors, vectorDimensions });
  }

  deserialize(bytes, { enableVectors = true, vectorDimensions = 64 } = {}) {
    const u8 = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
    const { ptr, len } = this.allocBytes(u8);
    try {
      const handle = this.exports.lattice_wasm_deserialize(
        ptr,
        len,
        enableVectors ? 1 : 0,
        vectorDimensions
      ) >>> 0;
      if (!handle) throw new Error('Failed to deserialize .ltdb database image');
      return new LatticeWasmDB(this, handle, { enableVectors, vectorDimensions });
    } finally {
      this.freeBytes(ptr, len);
    }
  }
}

export class LatticeWasmDB {
  constructor(engine, handle, config = {}) {
    this.engine = engine;
    this.handle = handle;
    this.config = config;
    this.closed = false;
  }

  ensureOpen() {
    if (this.closed || !this.handle) {
      throw new Error('LatticeWasmDB handle is closed');
    }
  }

  close() {
    if (!this.closed && this.handle) {
      this.engine.exports.lattice_close(this.handle);
      this.handle = 0;
      this.closed = true;
    }
  }

  query(cypher) {
    this.ensureOpen();
    const cypherBytes = textEncoder.encode(cypher);
    const { ptr, len } = this.engine.allocBytes(cypherBytes);
    const pairPtr = this.engine.allocScratchPair();
    try {
      const rc = this.engine.exports.lattice_wasm_query_json(
        this.handle,
        ptr,
        len,
        pairPtr,
        pairPtr + 4
      );
      this.engine.checkError(rc);
      return this.engine.readOwnedSliceJson(pairPtr);
    } finally {
      this.engine.freeBytes(pairPtr, 8);
      this.engine.freeBytes(ptr, len);
    }
  }

  graphSnapshot(maxNodes = 250) {
    this.ensureOpen();
    const pairPtr = this.engine.allocScratchPair();
    try {
      const rc = this.engine.exports.lattice_wasm_graph_json(
        this.handle,
        maxNodes,
        pairPtr,
        pairPtr + 4
      );
      this.engine.checkError(rc);
      return this.engine.readOwnedSliceJson(pairPtr);
    } finally {
      this.engine.freeBytes(pairPtr, 8);
    }
  }

  retrieveContext(
    queryText,
    {
      maxHops = 2,
      maxNodes = 15,
      maxTokens = 1500,
      useHashEmbed = true,
      activeOnly = false,
      asOfMs = null,
    } = {}
  ) {
    this.ensureOpen();
    const qBytes = textEncoder.encode(queryText || '');
    const { ptr, len } = this.engine.allocBytes(qBytes);
    const pairPtr = this.engine.allocScratchPair();
    try {
      const hasAsOf = asOfMs !== null && asOfMs !== undefined;
      const rc = this.engine.exports.lattice_wasm_retrieve_context_json(
        this.handle,
        ptr,
        len,
        maxHops,
        maxNodes,
        maxTokens,
        useHashEmbed ? 1 : 0,
        activeOnly ? 1 : 0,
        hasAsOf ? 1 : 0,
        hasAsOf ? BigInt(Math.trunc(asOfMs)) : 0n,
        pairPtr,
        pairPtr + 4
      );
      this.engine.checkError(rc);
      return this.engine.readOwnedSliceJson(pairPtr);
    } finally {
      this.engine.freeBytes(pairPtr, 8);
      this.engine.freeBytes(ptr, len);
    }
  }

  createNodeFtsIndex(label, property) {
    this.ensureOpen();
    const lbl = this.engine.allocCString(label);
    const prop = this.engine.allocCString(property);
    try {
      const rc = this.engine.exports.lattice_node_fts_index_create(this.handle, lbl.ptr, prop.ptr);
      if (rc !== -5) this.engine.checkError(rc); // ignore AlreadyExists (-5)
    } finally {
      this.engine.freeBytes(prop.ptr, prop.len);
      this.engine.freeBytes(lbl.ptr, lbl.len);
    }
  }

  createNodePropertyIndex(label, property) {
    this.ensureOpen();
    const lbl = this.engine.allocCString(label);
    const prop = this.engine.allocCString(property);
    try {
      const rc = this.engine.exports.lattice_node_property_index_create(
        this.handle,
        lbl.ptr,
        prop.ptr
      );
      if (rc !== -5) this.engine.checkError(rc);
    } finally {
      this.engine.freeBytes(prop.ptr, prop.len);
      this.engine.freeBytes(lbl.ptr, lbl.len);
    }
  }

  createNodeVectorIndex(label, property, dimensions = 64, metric = 0, m = 16, efConstruction = 200) {
    this.ensureOpen();
    const lbl = this.engine.allocCString(label);
    const prop = this.engine.allocCString(property);
    try {
      const rc = this.engine.exports.lattice_node_vector_index_create(
        this.handle,
        lbl.ptr,
        prop.ptr,
        dimensions,
        metric,
        m,
        efConstruction
      );
      if (rc !== -5) this.engine.checkError(rc);
    } finally {
      this.engine.freeBytes(prop.ptr, prop.len);
      this.engine.freeBytes(lbl.ptr, lbl.len);
    }
  }

  serialize() {
    this.ensureOpen();
    const pairPtr = this.engine.allocScratchPair();
    try {
      const rc = this.engine.exports.lattice_wasm_serialize(this.handle, pairPtr, pairPtr + 4);
      this.engine.checkError(rc);
      const view = new DataView(this.engine.memory.buffer);
      const dataPtr = view.getUint32(pairPtr, true);
      const dataLen = view.getUint32(pairPtr + 4, true);
      if (!dataPtr || dataLen === 0) return new Uint8Array(0);
      try {
        return new Uint8Array(this.engine.memory.buffer, dataPtr, dataLen).slice();
      } finally {
        this.engine.exports.lattice_free_bytes(dataPtr, dataLen);
      }
    } finally {
      this.engine.freeBytes(pairPtr, 8);
    }
  }

  fork() {
    this.ensureOpen();
    const forkHandle = this.engine.exports.lattice_wasm_fork(this.handle) >>> 0;
    if (!forkHandle) throw new Error('Failed to create Copy-on-Write database fork');
    return new LatticeWasmDB(this.engine, forkHandle, this.config);
  }

  diff(baseDb) {
    this.ensureOpen();
    baseDb.ensureOpen();
    const pairPtr = this.engine.allocScratchPair();
    try {
      const rc = this.engine.exports.lattice_wasm_diff_json(
        this.handle,
        baseDb.handle,
        pairPtr,
        pairPtr + 4
      );
      this.engine.checkError(rc);
      return this.engine.readOwnedSliceJson(pairPtr);
    } finally {
      this.engine.freeBytes(pairPtr, 8);
    }
  }

  merge(branchDb) {
    this.ensureOpen();
    branchDb.ensureOpen();
    const pairPtr = this.engine.allocScratchPair();
    try {
      const rc = this.engine.exports.lattice_wasm_merge_json(
        this.handle,
        branchDb.handle,
        pairPtr,
        pairPtr + 4
      );
      this.engine.checkError(rc);
      return this.engine.readOwnedSliceJson(pairPtr);
    } finally {
      this.engine.freeBytes(pairPtr, 8);
    }
  }
}

// ============================================================================
// Browser Persistence (OPFS + IndexedDB Snapshot Storage)
// ============================================================================

const IDB_NAME = 'latticedb_playground_v1';
const IDB_STORE = 'snapshots';

function openPlaygroundIdb() {
  return new Promise((resolve, reject) => {
    const req = indexedDB.open(IDB_NAME, 1);
    req.onupgradeneeded = () => {
      if (!req.result.objectStoreNames.contains(IDB_STORE)) {
        req.result.createObjectStore(IDB_STORE);
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

export async function saveSnapshotToBrowser(key, bytes) {
  let backend = 'indexeddb';
  if (typeof navigator !== 'undefined' && navigator.storage && navigator.storage.getDirectory) {
    try {
      const root = await navigator.storage.getDirectory();
      const fh = await root.getFileHandle(`${key}.ltdb`, { create: true });
      if (typeof fh.createWritable === 'function') {
        const writable = await fh.createWritable();
        await writable.write(bytes);
        await writable.close();
        backend = 'opfs';
      }
    } catch {
      // Fall through to IndexedDB
    }
  }
  if (typeof indexedDB !== 'undefined') {
    const db = await openPlaygroundIdb();
    await new Promise((resolve, reject) => {
      const tx = db.transaction(IDB_STORE, 'readwrite');
      tx.objectStore(IDB_STORE).put({ bytes, updatedAt: Date.now(), backend }, key);
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
    db.close();
  }
  return backend;
}

export async function loadSnapshotFromBrowser(key) {
  if (typeof navigator !== 'undefined' && navigator.storage && navigator.storage.getDirectory) {
    try {
      const root = await navigator.storage.getDirectory();
      const fh = await root.getFileHandle(`${key}.ltdb`, { create: false });
      const file = await fh.getFile();
      if (file.size > 0) {
        return {
          bytes: new Uint8Array(await file.arrayBuffer()),
          backend: 'opfs',
          updatedAt: file.lastModified,
        };
      }
    } catch {
      // Fall through to IndexedDB
    }
  }
  if (typeof indexedDB !== 'undefined') {
    const db = await openPlaygroundIdb();
    const record = await new Promise((resolve, reject) => {
      const tx = db.transaction(IDB_STORE, 'readonly');
      const req = tx.objectStore(IDB_STORE).get(key);
      req.onsuccess = () => resolve(req.result || null);
      req.onerror = () => reject(req.error);
    });
    db.close();
    if (record && record.bytes && record.bytes.byteLength > 0) {
      return {
        bytes: record.bytes instanceof Uint8Array ? record.bytes : new Uint8Array(record.bytes),
        backend: 'indexeddb',
        updatedAt: record.updatedAt || Date.now(),
      };
    }
  }
  return null;
}

export async function clearBrowserSnapshot(key) {
  if (typeof navigator !== 'undefined' && navigator.storage && navigator.storage.getDirectory) {
    try {
      const root = await navigator.storage.getDirectory();
      await root.removeEntry(`${key}.ltdb`);
    } catch {
      // Ignore if absent
    }
  }
  if (typeof indexedDB !== 'undefined') {
    const db = await openPlaygroundIdb();
    await new Promise((resolve, reject) => {
      const tx = db.transaction(IDB_STORE, 'readwrite');
      tx.objectStore(IDB_STORE).delete(key);
      tx.oncomplete = () => resolve();
      tx.onerror = () => reject(tx.error);
    });
    db.close();
  }
}
