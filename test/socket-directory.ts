import { mkdtempSync } from 'node:fs';

// The default macOS TMPDIR alone can consume most of a Unix socket path.
export const socketDirectory = () => mkdtempSync('/tmp/lictor-');
