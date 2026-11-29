import { describe, expect, expectTypeOf, it } from 'vitest';
import { ERROR_CLASSES, type ErrorClass } from '#platform/port/errors';
import { STEP_ERROR_CLASSES, type StepErrorClass } from '#db/enums';

const ADR_0005_CLASSES =
  'ADR-0005: "Values are stored as `text` + `CHECK` with exactly: `retryable, ambiguous, rate_limited, abuse_warning, window_closed, already_done, permanent, expired` (the class names become the port contract; the design doc\'s `step_executions` CHECK list carries `expired` too)"';

describe(`${ADR_0005_CLASSES}: error-class contract`, () => {
  it('port ERROR_CLASSES equals db STEP_ERROR_CLASSES, in order', () => {
    expect(ERROR_CLASSES).toEqual(STEP_ERROR_CLASSES);
    expectTypeOf<ErrorClass>().toEqualTypeOf<StepErrorClass>();
  });
});
