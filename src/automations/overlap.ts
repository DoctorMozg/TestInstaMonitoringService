import type { DefinitionV1 } from './definition.ts';
import { normalizeForMatching } from './keyword-matcher.ts';
import { STEP_DEFINITIONS } from './steps.ts';
import type { CommentTrigger } from './triggers.ts';

// ADR-0003 overlap warning: the caller passes the account's other enabled automations, and a warning never rejects.

type OverlapWarning = { automationId: string; name: string; keyword: string };

function sendsDm(definition: DefinitionV1): boolean {
  return definition.steps.some((step) => STEP_DEFINITIONS[step.type].sends === 'dm');
}

function scopesOverlap(a: CommentTrigger['posts'], b: CommentTrigger['posts']): boolean {
  return a === 'all' || b === 'all' || a.some((post) => b.includes(post));
}

export function findOverlaps(
  candidate: { id?: string; definition: DefinitionV1 },
  others: ReadonlyArray<{ id: string; name: string; definition: DefinitionV1 }>,
): OverlapWarning[] {
  if (!sendsDm(candidate.definition)) return [];
  const candidateTrigger = candidate.definition.trigger;
  // "Same keyword" means equal under the matcher's own normalization, not substring containment.
  const wanted = new Set(candidateTrigger.keywords.map(normalizeForMatching));
  const warnings: OverlapWarning[] = [];
  for (const other of others) {
    // A republish compares against the automation's own current version, which is not an overlap.
    if (other.id === candidate.id) continue;
    if (!sendsDm(other.definition)) continue;
    if (!scopesOverlap(candidateTrigger.posts, other.definition.trigger.posts)) continue;
    const seen = new Set<string>();
    for (const keyword of other.definition.trigger.keywords) {
      const normalized = normalizeForMatching(keyword);
      if (!wanted.has(normalized) || seen.has(normalized)) continue;
      seen.add(normalized);
      // The raw keyword is reported because that is the text the customer typed there.
      warnings.push({ automationId: other.id, name: other.name, keyword });
    }
  }
  return warnings;
}
