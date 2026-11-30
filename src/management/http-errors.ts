// A client-facing failure: the error handler answers its status and code, and its message is shown as is.
export class HttpError extends Error {
  readonly status: number;
  readonly code: string;
  readonly details: unknown;

  constructor(status: number, code: string, message: string, details?: unknown) {
    if (!Number.isInteger(status) || status < 400 || status > 599) {
      throw new RangeError(
        `HttpError: status must be an integer from 400 to 599: ${String(status)}`,
      );
    }
    if (code === '') throw new RangeError('HttpError: code must be non-empty');
    super(message);
    this.name = 'HttpError';
    this.status = status;
    this.code = code;
    this.details = details;
  }
}
