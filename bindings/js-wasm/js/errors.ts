export type ErrorCode =
  | "ERR_FENCED"
  | "ERR_NOT_FOUND"
  | "ERR_ALREADY_EXISTS"
  | "ERR_READ_ONLY"
  | "ERR_CORRUPT_CHUNK"
  | "ERR_UNSUPPORTED_VERSION"
  | "ERR_STORAGE"
  | "ERR_INVALID_INPUT"
  | "ERR_SQLITE"
  | "ERR_INTERNAL";

export class BuckliteError extends Error {
  readonly code: ErrorCode;

  constructor(code: ErrorCode, message: string) {
    super(message);
    this.name = "BuckliteError";
    this.code = code;
  }
}

const KNOWN_CODES: ReadonlySet<string> = new Set([
  "ERR_FENCED",
  "ERR_NOT_FOUND",
  "ERR_ALREADY_EXISTS",
  "ERR_READ_ONLY",
  "ERR_CORRUPT_CHUNK",
  "ERR_UNSUPPORTED_VERSION",
  "ERR_STORAGE",
  "ERR_INVALID_INPUT",
  "ERR_SQLITE",
  "ERR_INTERNAL",
]);

export function parseError(err: unknown, fallbackCode: ErrorCode = "ERR_INTERNAL"): BuckliteError {
  if (err instanceof BuckliteError) {
    return err;
  }
  const raw = err instanceof Error ? err.message : String(err);
  const match = raw.match(/\[(ERR_[A-Z_]+)\]\s*(.*)$/s);
  if (match && KNOWN_CODES.has(match[1])) {
    return new BuckliteError(match[1] as ErrorCode, match[2] || raw);
  }
  return new BuckliteError(fallbackCode, raw);
}
