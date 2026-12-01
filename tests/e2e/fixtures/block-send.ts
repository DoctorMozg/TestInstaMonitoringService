import { registerHooks } from 'node:module';

// Instrument the fake adapter only; the worker entry point and runner remain unchanged.
registerHooks({
  load(url, context, nextLoad) {
    const result = nextLoad(url, context);
    if (!url.endsWith('/src/platform/fake/fake-platform.ts')) return result;
    if (result.source == null) throw new Error('fake adapter has no source');
    const source =
      typeof result.source === 'string' ? result.source : new TextDecoder().decode(result.source);
    const original =
      'return new FakePlatformImpl(opts.clock ?? new SyntheticClock(), pattern, pageSize, idPrefix);';
    const block = "return this.#block('replyToComment', signal, NON_DM_CONTEXT);";
    if (!source.includes(original) || !source.includes(block))
      throw new Error('blocking fake fixture could not find factory or send');
    return {
      ...result,
      source: source
        .replace(
          original,
          "const fake = new FakePlatformImpl(opts.clock ?? new SyntheticClock(), pattern, pageSize, idPrefix); fake.blockForever('replyToComment'); return fake;",
        )
        .replace(block, "process.stderr.write('TEST_BLOCKED_SEND\\n'); " + block),
    };
  },
});
