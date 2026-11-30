import type { ErrorClass, PauseAction, PlatformError } from '#platform/port/errors';

type ErrorAction =
  | 'ambiguous'
  | 'retry'
  | 'pause_account'
  | 'pause_app'
  | 'paused_abuse'
  | 'pause_1996'
  | 'reauth_and_fail'
  | 'fail_terminal'
  | 'already_done';

// err.message stays out of the text: it can carry Meta's message, which may echo user content.
function classifierBreach(errorClass: ErrorClass, action: PauseAction): Error {
  return new Error(
    `decideAction: classifier produced ${errorClass} with unexpected action ${String(action)}`,
  );
}

export function decideAction(err: PlatformError): ErrorAction {
  const { errorClass, action } = err;
  switch (errorClass) {
    case 'ambiguous':
      return 'ambiguous';
    case 'retryable':
      return 'retry';
    case 'rate_limited':
      if (action === 'pause_account' || action === 'pause_app') return action;
      throw classifierBreach(errorClass, action);
    case 'abuse_warning':
      if (action === 'paused_abuse' || action === 'pause_1996') return action;
      throw classifierBreach(errorClass, action);
    case 'permanent':
      return action === 'reauth_required' ? 'reauth_and_fail' : 'fail_terminal';
    case 'window_closed':
    case 'expired':
      return 'fail_terminal';
    case 'already_done':
      return 'already_done';
    default: {
      const unhandled: never = errorClass;
      throw new Error(`decideAction: unhandled error class ${String(unhandled)}`);
    }
  }
}
