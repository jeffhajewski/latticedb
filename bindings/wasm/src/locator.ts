/**
 * Environment-specific default URL candidates for the bundled `lattice.wasm` module.
 *
 * Replaced during build with ESM (`import.meta.url`) and CJS (`__dirname`) implementations.
 */
export function defaultWasmUrls(): URL[] {
  return [];
}
