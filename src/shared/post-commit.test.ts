import { beforeEach, describe, expect, it } from 'vitest';
import { PostCommit } from './post-commit.ts';

const ADR_0008_ROW_9 =
  'ADR-0008 row 9: "Event counters are incremented after the transaction commits, so a rolled-back transition is never counted"';

describe(`${ADR_0008_ROW_9}: PostCommit`, () => {
  let calls: string[];
  let pc: PostCommit;
  const record =
    (name: string): (() => void) =>
    () => {
      calls.push(name);
    };

  beforeEach(() => {
    calls = [];
    pc = new PostCommit();
  });

  it('callbacks run only on flush', () => {
    pc.add(record('a'));
    pc.add(record('b'));
    expect(calls).toEqual([]);
    pc.flush();
    expect(calls).toEqual(['a', 'b']);
  });

  it('flush runs each callback once', () => {
    pc.add(record('a'));
    pc.flush();
    pc.flush();
    expect(calls).toEqual(['a']);
  });

  it('callbacks never run after discard', () => {
    pc.add(record('a'));
    pc.discard();
    pc.flush();
    expect(calls).toEqual([]);
  });

  it('collects again after a flush', () => {
    pc.add(record('a'));
    pc.flush();
    pc.add(record('b'));
    pc.flush();
    expect(calls).toEqual(['a', 'b']);
  });

  it('a throwing callback propagates and is not re-run', () => {
    let thrown = 0;
    pc.add(() => {
      thrown++;
      throw new Error('boom');
    });
    pc.add(record('b'));
    expect(() => {
      pc.flush();
    }).toThrow('boom');
    pc.flush();
    expect(thrown).toBe(1);
    expect(calls).toEqual([]);
  });
});
