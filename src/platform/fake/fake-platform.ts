import type { Clock } from '#clock/clock';
import { classify, type ClassifyContext, type RawPlatformFailure } from '#platform/port/classify';
import type { ErrorPhase, PlatformError, UsageInfo } from '#platform/port/errors';
import type { PlatformGateway } from '#platform/port/gateway';
import type { AfterWriteCause, BeforeWriteCause, EchoMode, FakeOutcome } from './scenarios.ts';

export type FakeMethod = keyof PlatformGateway;

export interface FakePlatformOptions {
  alreadyRepliedPattern?: RegExp;
  clock?: Clock;
  pageSize?: number;
  idPrefix?: string;
}

export interface FakeEcho {
  readonly mid: string;
  readonly accountId: string;
  readonly recipientIgsid: string;
  readonly text: string;
  // The send's clock reading, not the emit or flush time.
  readonly sentAt: Date;
}

export interface FakeComment {
  readonly id: string;
  readonly authorId: string;
  readonly text: string;
  readonly parentId: string | null;
  readonly timestamp: Date;
}

export interface FakeCommentSeed {
  id: string;
  authorId: string;
  text: string;
  parentId?: string | null;
  timestamp?: Date;
}

export interface FakeCommentStore {
  add(seed: FakeCommentSeed): FakeComment;
  get(id: string): FakeComment | undefined;
  repliesOf(commentId: string): FakeComment[];
}

type Input<M extends FakeMethod> = Parameters<PlatformGateway[M]>[0];

export type FakeCall = {
  [M in FakeMethod]: {
    readonly seq: number;
    readonly method: M;
    readonly input: Input<M>;
    readonly at: Date;
    // Set by a successful listCommentReplies only.
    pages: number | null;
  };
}[FakeMethod];

export interface FakePlatform {
  readonly gateway: PlatformGateway;
  script(method: FakeMethod, ...outcomes: FakeOutcome[]): void;
  readonly calls: readonly FakeCall[];
  onEcho(cb: (echo: FakeEcho) => void): void;
  // Emits every pending delayed echo in queue order, ignoring delayMs; returns how many were emitted.
  flushEchoes(): number;
  readonly comments: FakeCommentStore;
  blockForever(method: FakeMethod): void;
  reset(): void;
}

type FakeRequest = {
  [M in FakeMethod]: { readonly method: M; readonly input: Input<M> };
}[FakeMethod];
type QueueEntry = FakeOutcome | { readonly kind: 'block_forever' };
type Failure = Exclude<FakeOutcome, { kind: 'success' }>;
type CallContext = Omit<ClassifyContext, 'alreadyRepliedPattern'>;
type CommentReply = Awaited<ReturnType<PlatformGateway['listCommentReplies']>>[number];

const WRITE_METHODS: ReadonlySet<FakeMethod> = new Set<FakeMethod>([
  'replyToComment',
  'sendPrivateReply',
  'sendMessage',
]);
const DM_METHODS: ReadonlySet<FakeMethod> = new Set<FakeMethod>([
  'sendPrivateReply',
  'sendMessage',
]);
const READ_METHODS: ReadonlySet<FakeMethod> = new Set<FakeMethod>([
  'listCommentReplies',
  'getSubscribedApps',
  'subscribe',
]);
const METHODS: ReadonlySet<FakeMethod> = new Set([...WRITE_METHODS, ...READ_METHODS]);
const DEFAULT_PAGE_SIZE = 25;
const DEFAULT_ALREADY_REPLIED = /already replied/i;
const DEFAULT_SUCCESS: FakeOutcome = {
  kind: 'success',
  echo: null,
  usage: null,
  recipientId: null,
  fields: null,
};
// The channel only matters for already_done, which only private replies can reach.
const NON_DM_CONTEXT: CallContext = { channel: 'public_reply', retryAfterAmbiguous: false };

const BEFORE_WRITE_MESSAGES: Record<BeforeWriteCause, string> = {
  refused: 'connection refused',
  dns: 'DNS lookup failed',
  connect_timeout: 'connect timeout',
};
const AFTER_WRITE_MESSAGES: Record<AfterWriteCause, string> = {
  timeout: 'read timeout after send',
  reset: 'connection reset after send',
};

function toRaw(entry: Failure): RawPlatformFailure {
  const transport = { code: null, subcode: null, usage: null };
  switch (entry.kind) {
    case 'before_write_network':
      return {
        ...transport,
        httpStatus: null,
        message: BEFORE_WRITE_MESSAGES[entry.cause],
        phase: 'before_write',
        hasMetaErrorBody: false,
      };
    case 'after_write_network':
      return {
        ...transport,
        httpStatus: null,
        message: AFTER_WRITE_MESSAGES[entry.cause],
        phase: 'after_write',
        hasMetaErrorBody: false,
      };
    case 'server_error':
      return {
        ...transport,
        httpStatus: 500,
        message: entry.withMetaBody ? 'An unknown error occurred' : null,
        phase: 'after_write',
        hasMetaErrorBody: entry.withMetaBody,
      };
    case 'meta_error':
      return {
        httpStatus: entry.httpStatus,
        code: entry.code,
        subcode: entry.subcode,
        message: entry.message,
        phase: 'after_write',
        hasMetaErrorBody: true,
        usage: entry.usage,
      };
    case 'read_error':
      return {
        ...transport,
        httpStatus: 500,
        message: 'An unexpected error has occurred',
        phase: 'after_write',
        hasMetaErrorBody: true,
      };
  }
}

function abortRaw(phase: ErrorPhase): RawPlatformFailure {
  return {
    httpStatus: null,
    code: null,
    subcode: null,
    message: phase === 'before_write' ? 'aborted before write' : 'aborted after write',
    phase,
    hasMetaErrorBody: false,
    usage: null,
  };
}

function usageOf(entry: FakeOutcome): UsageInfo | null {
  return entry.kind === 'success' ? entry.usage : null;
}

// The fake never reads host time (ADR-0006), so tests without a clock still get increasing times.
class SyntheticClock implements Clock {
  #ms = Date.UTC(2026, 0, 1);

  now(): Date {
    const reading = new Date(this.#ms);
    this.#ms += 1_000;
    return reading;
  }
}

class FakeComments implements FakeCommentStore {
  readonly #clock: Clock;
  readonly #byId = new Map<string, FakeComment>();

  constructor(clock: Clock) {
    this.#clock = clock;
  }

  add(seed: FakeCommentSeed): FakeComment {
    if (seed.id === '') throw new Error('FakeCommentStore.add: a comment needs a non-empty id');
    if (this.#byId.has(seed.id)) {
      throw new Error(`FakeCommentStore.add: comment id ${JSON.stringify(seed.id)} already exists`);
    }
    const timestamp = new Date((seed.timestamp ?? this.#clock.now()).getTime());
    if (Number.isNaN(timestamp.getTime())) {
      throw new Error(
        `FakeCommentStore.add: comment ${JSON.stringify(seed.id)} has an invalid timestamp`,
      );
    }
    const comment: FakeComment = {
      id: seed.id,
      authorId: seed.authorId,
      text: seed.text,
      parentId: seed.parentId ?? null,
      timestamp,
    };
    this.#byId.set(comment.id, comment);
    return comment;
  }

  get(id: string): FakeComment | undefined {
    return this.#byId.get(id);
  }

  repliesOf(commentId: string): FakeComment[] {
    return [...this.#byId.values()].filter((c) => c.parentId === commentId);
  }

  clear(): void {
    this.#byId.clear();
  }
}

class FakePlatformImpl implements FakePlatform {
  readonly gateway: PlatformGateway;
  readonly calls: FakeCall[] = [];
  readonly comments: FakeComments;
  readonly #clock: Clock;
  readonly #pattern: RegExp;
  readonly #pageSize: number;
  readonly #idPrefix: string;
  readonly #queues = new Map<FakeMethod, QueueEntry[]>();
  readonly #listeners: Array<(echo: FakeEcho) => void> = [];
  readonly #pending: FakeEcho[] = [];
  readonly #subscriptions = new Map<string, string[]>();
  readonly #generatedRecipients = new Map<string, string>();
  #seq = 0;
  #commentIds = 0;
  #mids = 0;
  #igsids = 0;

  constructor(clock: Clock, pattern: RegExp, pageSize: number, idPrefix: string) {
    this.#clock = clock;
    this.#pattern = pattern;
    this.#pageSize = pageSize;
    this.#idPrefix = idPrefix;
    this.comments = new FakeComments(clock);
    this.gateway = {
      replyToComment: (input, signal) => this.#replyToComment(input, signal),
      sendPrivateReply: (input, signal) => this.#sendPrivateReply(input, signal),
      sendMessage: (input, signal) => this.#sendMessage(input, signal),
      listCommentReplies: (input, signal) => this.#listCommentReplies(input, signal),
      getSubscribedApps: (input, signal) => this.#getSubscribedApps(input, signal),
      subscribe: (input, signal) => this.#subscribe(input, signal),
    };
  }

  script(method: FakeMethod, ...outcomes: FakeOutcome[]): void {
    if (!METHODS.has(method)) {
      throw new TypeError(`FakePlatform.script: unknown method ${JSON.stringify(method)}`);
    }
    if (outcomes.length === 0) {
      throw new TypeError(`FakePlatform.script: ${method} needs at least one outcome`);
    }
    // Validate all first so a rejected call leaves the queue unchanged.
    for (const outcome of outcomes) this.#assertFits(method, outcome);
    this.#queue(method).push(...outcomes);
  }

  blockForever(method: FakeMethod): void {
    if (!METHODS.has(method)) {
      throw new TypeError(`FakePlatform.blockForever: unknown method ${JSON.stringify(method)}`);
    }
    this.#queue(method).push({ kind: 'block_forever' });
  }

  onEcho(cb: (echo: FakeEcho) => void): void {
    this.#listeners.push(cb);
  }

  flushEchoes(): number {
    // Echoes queued by a listener during this flush wait for the next one.
    const count = this.#pending.length;
    let emitted = 0;
    for (let i = 0; i < count; i++) {
      // Shift before emitting, so a throwing listener loses only the echo it was handed.
      const echo = this.#pending.shift();
      if (echo === undefined) break;
      this.#emit(echo);
      emitted++;
    }
    return emitted;
  }

  reset(): void {
    this.calls.length = 0;
    this.#queues.clear();
    this.comments.clear();
    this.#subscriptions.clear();
    this.#pending.length = 0;
    this.#generatedRecipients.clear();
    this.#seq = 0;
    this.#commentIds = 0;
    this.#mids = 0;
    this.#igsids = 0;
  }

  async #replyToComment(
    input: Input<'replyToComment'>,
    signal: AbortSignal,
  ): Promise<{ commentId: string; usage: UsageInfo | null }> {
    const { call, entry } = this.#begin(
      { method: 'replyToComment', input: { ...input } },
      signal,
      NON_DM_CONTEXT,
    );
    if (entry.kind === 'block_forever') {
      return this.#block('replyToComment', signal, NON_DM_CONTEXT);
    }
    return this.#settle(entry, NON_DM_CONTEXT, () => {
      const id = this.#nextCommentId();
      // ADR-0005: a reply to a reply attaches to the top-level comment (parent_id ?? comment_id).
      const parentId = this.comments.get(input.commentId)?.parentId ?? input.commentId;
      this.comments.add({
        id,
        authorId: input.accountId,
        text: input.text,
        parentId,
        timestamp: call.at,
      });
      return { commentId: id, usage: usageOf(entry) };
    });
  }

  async #sendPrivateReply(
    input: Input<'sendPrivateReply'>,
    signal: AbortSignal,
  ): Promise<{ messageId: string; recipientId: string; usage: UsageInfo | null }> {
    const ctx: CallContext = {
      channel: 'private_reply',
      retryAfterAmbiguous: input.retryAfterAmbiguous,
    };
    const { call, entry } = this.#begin(
      { method: 'sendPrivateReply', input: { ...input } },
      signal,
      ctx,
    );
    if (entry.kind === 'block_forever') return this.#block('sendPrivateReply', signal, ctx);
    return this.#settle(entry, ctx, (echo) => {
      const recipientId =
        (entry.kind === 'success' ? entry.recipientId : null) ??
        this.comments.get(input.commentId)?.authorId ??
        this.#generatedRecipient(input.commentId);
      const messageId = this.#sendDm(
        {
          accountId: input.accountId,
          recipientIgsid: recipientId,
          text: input.text,
          sentAt: call.at,
        },
        echo,
      );
      return { messageId, recipientId, usage: usageOf(entry) };
    });
  }

  async #sendMessage(
    input: Input<'sendMessage'>,
    signal: AbortSignal,
  ): Promise<{ messageId: string; usage: UsageInfo | null }> {
    const ctx: CallContext = { channel: 'dm', retryAfterAmbiguous: false };
    const { call, entry } = this.#begin(
      { method: 'sendMessage', input: { ...input } },
      signal,
      ctx,
    );
    if (entry.kind === 'block_forever') return this.#block('sendMessage', signal, ctx);
    return this.#settle(entry, ctx, (echo) => {
      const messageId = this.#sendDm(
        {
          accountId: input.accountId,
          recipientIgsid: input.recipientIgsid,
          text: input.text,
          sentAt: call.at,
        },
        echo,
      );
      return { messageId, usage: usageOf(entry) };
    });
  }

  async #listCommentReplies(
    input: Input<'listCommentReplies'>,
    signal: AbortSignal,
  ): Promise<CommentReply[]> {
    const { call, entry } = this.#begin(
      { method: 'listCommentReplies', input: { ...input } },
      signal,
      NON_DM_CONTEXT,
    );
    if (entry.kind === 'block_forever') {
      return this.#block('listCommentReplies', signal, NON_DM_CONTEXT);
    }
    return this.#settle(entry, NON_DM_CONTEXT, () => {
      const all = this.comments.repliesOf(input.commentId);
      const replies: CommentReply[] = [];
      let pages = 0;
      // An empty read is still one request, so it counts as one page.
      for (let offset = 0; pages === 0 || offset < all.length; offset += this.#pageSize) {
        for (const c of all.slice(offset, offset + this.#pageSize)) {
          replies.push({
            id: c.id,
            fromId: c.authorId,
            text: c.text,
            timestamp: new Date(c.timestamp.getTime()),
            parentId: c.parentId,
          });
        }
        pages++;
      }
      call.pages = pages;
      return replies;
    });
  }

  async #getSubscribedApps(
    input: Input<'getSubscribedApps'>,
    signal: AbortSignal,
  ): Promise<{ fields: string[] }> {
    const { entry } = this.#begin(
      { method: 'getSubscribedApps', input: { ...input } },
      signal,
      NON_DM_CONTEXT,
    );
    if (entry.kind === 'block_forever') {
      return this.#block('getSubscribedApps', signal, NON_DM_CONTEXT);
    }
    return this.#settle(entry, NON_DM_CONTEXT, () => ({
      fields: [
        ...((entry.kind === 'success' ? entry.fields : null) ??
          this.#subscriptions.get(input.accountId) ??
          []),
      ],
    }));
  }

  async #subscribe(input: Input<'subscribe'>, signal: AbortSignal): Promise<void> {
    const { entry } = this.#begin(
      { method: 'subscribe', input: { ...input, fields: [...input.fields] } },
      signal,
      NON_DM_CONTEXT,
    );
    if (entry.kind === 'block_forever') return this.#block('subscribe', signal, NON_DM_CONTEXT);
    this.#settle(entry, NON_DM_CONTEXT, () => {
      this.#subscriptions.set(input.accountId, [...input.fields]);
    });
  }

  // The only clock reading per call, so the call's at, an echo's sentAt and a reply's timestamp agree.
  #begin(
    request: FakeRequest,
    signal: AbortSignal,
    ctx: CallContext,
  ): { call: FakeCall; entry: QueueEntry } {
    const call: FakeCall = { seq: ++this.#seq, ...request, at: this.#clock.now(), pages: null };
    this.calls.push(call);
    // The request never left, so a scripted outcome stays queued for the next real request.
    if (signal.aborted) throw this.#fail(abortRaw('before_write'), ctx);
    return { call, entry: this.#queue(request.method).shift() ?? DEFAULT_SUCCESS };
  }

  #block(method: FakeMethod, signal: AbortSignal, ctx: CallContext): Promise<never> {
    const phase: ErrorPhase = WRITE_METHODS.has(method) ? 'after_write' : 'before_write';
    return new Promise<never>((_, reject) => {
      signal.addEventListener(
        'abort',
        () => {
          reject(this.#fail(abortRaw(phase), ctx));
        },
        { once: true },
      );
    });
  }

  #settle<R>(entry: FakeOutcome, ctx: CallContext, land: (echo: EchoMode) => R): R {
    switch (entry.kind) {
      case 'success':
        return land(entry.echo ?? 'emit');
      case 'after_write_network':
      case 'meta_error':
        if (entry.landed) land(entry.echo ?? 'emit');
        throw this.#fail(toRaw(entry), ctx);
      case 'before_write_network':
      case 'server_error':
      case 'read_error':
        throw this.#fail(toRaw(entry), ctx);
    }
  }

  #fail(raw: RawPlatformFailure, ctx: CallContext): PlatformError {
    return classify(raw, { ...ctx, alreadyRepliedPattern: this.#pattern });
  }

  #sendDm(message: Omit<FakeEcho, 'mid'>, mode: EchoMode): string {
    const mid = `${this.#idPrefix}fake-mid-${String(++this.#mids)}`;
    const echo: FakeEcho = { ...message, mid, sentAt: new Date(message.sentAt.getTime()) };
    if (mode === 'emit') this.#emit(echo);
    else if (mode !== 'withhold') this.#pending.push(echo);
    return mid;
  }

  #emit(echo: FakeEcho): void {
    for (const listener of this.#listeners) listener(echo);
  }

  // Skips ids a test seeded, so a generated reply never collides with one.
  #nextCommentId(): string {
    let id: string;
    do {
      id = `${this.#idPrefix}fake-comment-${String(++this.#commentIds)}`;
    } while (this.comments.get(id) !== undefined);
    return id;
  }

  // A real comment has one author, so retries to the same unseeded comment reach the same IGSID.
  #generatedRecipient(commentId: string): string {
    const known = this.#generatedRecipients.get(commentId);
    if (known !== undefined) return known;
    const generated = `${this.#idPrefix}fake-igsid-${String(++this.#igsids)}`;
    this.#generatedRecipients.set(commentId, generated);
    return generated;
  }

  #queue(method: FakeMethod): QueueEntry[] {
    let queue = this.#queues.get(method);
    if (queue === undefined) {
      queue = [];
      this.#queues.set(method, queue);
    }
    return queue;
  }

  #assertFits(method: FakeMethod, outcome: FakeOutcome): void {
    const invalid = (option: string | null): TypeError =>
      new TypeError(
        `FakePlatform.script: ${outcome.kind}${option === null ? '' : `.${option}`} is not valid for ${method}`,
      );
    switch (outcome.kind) {
      case 'success':
        if (outcome.echo !== null && !DM_METHODS.has(method)) throw invalid('echo');
        if (outcome.recipientId !== null && method !== 'sendPrivateReply') {
          throw invalid('recipientId');
        }
        if (outcome.fields !== null && method !== 'getSubscribedApps') throw invalid('fields');
        if (outcome.usage !== null && !WRITE_METHODS.has(method)) throw invalid('usage');
        return;
      case 'after_write_network':
      case 'meta_error':
        if (outcome.landed && !WRITE_METHODS.has(method)) throw invalid('landed');
        if (outcome.echo !== null && !DM_METHODS.has(method)) throw invalid('echo');
        if (outcome.echo !== null && !outcome.landed) {
          throw new TypeError(`FakePlatform.script: ${outcome.kind}.echo needs landed: true`);
        }
        return;
      case 'before_write_network':
      case 'server_error':
        return;
      case 'read_error':
        if (!READ_METHODS.has(method)) throw invalid(null);
        return;
    }
  }
}

export function createFakePlatform(opts: FakePlatformOptions = {}): FakePlatform {
  const pageSize = opts.pageSize ?? DEFAULT_PAGE_SIZE;
  if (!Number.isInteger(pageSize) || pageSize < 1) {
    throw new RangeError(`pageSize: expected an integer >= 1, got ${String(pageSize)}`);
  }
  const pattern = opts.alreadyRepliedPattern ?? DEFAULT_ALREADY_REPLIED;
  if (!(pattern instanceof RegExp)) {
    const shown = typeof pattern === 'string' ? JSON.stringify(pattern) : String(pattern);
    throw new TypeError(`alreadyRepliedPattern: expected a RegExp, got ${shown}`);
  }
  const idPrefix = opts.idPrefix ?? '';
  if (typeof idPrefix !== 'string') throw new TypeError('idPrefix: expected a string');
  return new FakePlatformImpl(opts.clock ?? new SyntheticClock(), pattern, pageSize, idPrefix);
}
