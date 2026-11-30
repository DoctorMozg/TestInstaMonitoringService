// ADR-0003: the definition and executor registries must list the same step types, checked at worker start and in CI.
export function assertSameStepKeys(
  definitionKeys: readonly string[],
  executorKeys: readonly string[],
): void {
  const definitions = new Set(definitionKeys);
  const executors = new Set(executorKeys);
  const noExecutor = definitionKeys.filter((key) => !executors.has(key));
  const noDefinition = executorKeys.filter((key) => !definitions.has(key));
  if (noExecutor.length === 0 && noDefinition.length === 0) return;
  throw new Error(
    `step registries diverge: definitions without an executor [${noExecutor.join(', ')}], executors without a definition [${noDefinition.join(', ')}]`,
  );
}
