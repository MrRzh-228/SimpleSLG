/** 服务端明确标记可重试的错误，轮询器可据此区分瞬时繁忙与永久失败。 */
export class RequestError extends Error {
  readonly code: string;
  readonly retryable: boolean;

  constructor(code: string, retryable: boolean) {
    super(code);
    this.name = "RequestError";
    this.code = code;
    this.retryable = retryable;
  }
}

const terminalStatuses = new Set([
  "completed",
  "complete",
  "arrived",
  "succeeded",
  "failed",
  "cancelled",
]);

/** MySQL tasks 使用 succeeded，而 world 聚合通常使用 completed；两者都是成功终态。 */
export function isTerminalStatus(value: string): boolean {
  return terminalStatuses.has(value);
}

export function isRetryableFailure(error: unknown): boolean {
  return error instanceof RequestError && error.retryable;
}
