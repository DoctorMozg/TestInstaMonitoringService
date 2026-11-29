import { z } from 'zod';

// ADR-0007 row 13: trim, lowercase the domain, Zod email syntax check; no MX or SMTP lookup.

type ValidationResult = { ok: true; value: string } | { ok: false };

const EMAIL = z.email();

function validateEmail(raw: string): ValidationResult {
  const trimmed = raw.trim();
  const at = trimmed.lastIndexOf('@');
  // Local parts are case-sensitive under RFC 5321, so only the domain is lowercased.
  const candidate =
    at < 0 ? trimmed : trimmed.slice(0, at + 1) + trimmed.slice(at + 1).toLowerCase();
  // The rejection carries no reason or value: the input is personal data.
  return EMAIL.safeParse(candidate).success ? { ok: true, value: candidate } : { ok: false };
}

export const VALIDATORS = { email: { validate: validateEmail } };
