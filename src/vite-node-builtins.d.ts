/** Minimal declarations kept local because the app's typecheck does not ship @types/node. */
declare module 'node:fs' {
  export function existsSync(path: string): boolean
  export function readdirSync(
    path: string,
    options: { withFileTypes: true },
  ): Array<{ name: string; isDirectory(): boolean }>
  export function unlinkSync(path: string): void
}

declare module 'node:path' {
  export function resolve(...paths: string[]): string
}
