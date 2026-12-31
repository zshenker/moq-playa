import { describe, it, expect } from 'vitest';
import { ProbeMeter, UpshiftProbe, DEFAULT_UPSHIFT_PROBE_OPTIONS, type ProbeVerdict } from './upshift-probe.js';

describe('ProbeMeter', () => {
  it('excludes the first object and counts live bytes inside the window', () => {
    const meter = new ProbeMeter();
    meter.observeLive(50_000, 0); // before the first probe object: ignored
    meter.observeProbe(10_000, 1_000); // pays for the round trip: excluded
    meter.observeProbe(20_000, 51_000);
    meter.observeLive(5_000, 60_000);
    meter.observeProbe(25_000, 101_000);
    const result = meter.result(1, 1);
    expect(result).toEqual({ kind: 'measured', linkKbps: 50_000 * 8 / 100_000 * 1000, bytes: 50_000, durationUs: 100_000, early: false, lowerBound: false });
  });

  it('is inconclusive with too few objects or bytes', () => {
    const meter = new ProbeMeter();
    meter.observeProbe(1_000, 0);
    expect(meter.result(1, 1).kind).toBe('inconclusive');
    meter.observeProbe(1_000, 10);
    expect(meter.result(5_000, 1)).toMatchObject({ kind: 'inconclusive' });
  });

  it('without a send time, times a burst shorter than the minimum window against that window', () => {
    const meter = new ProbeMeter();
    meter.observeProbe(1_000, 0);
    meter.observeProbe(40_000, 5_000);
    expect(meter.result(1, 20_000)).toMatchObject({ kind: 'measured', linkKbps: 41_000 * 8 / 20_000 * 1000, durationUs: 20_000, lowerBound: true });
  });

  it('scores a short burst from the FETCH send, so a batched burst cannot overstate the link', () => {
    // 8 kB that really trickled in at ~400 kbps over 160 ms, but a busy main
    // thread handled every object at once at 200 ms.
    const meter = new ProbeMeter(0);
    for (let i = 0; i < 8; i++) meter.observeProbe(1_000, 200_000);
    const result = meter.result(1, 40_000);
    expect(result).toMatchObject({ kind: 'measured', lowerBound: true, bytes: 8_000, durationUs: 200_000 });
    expect(result.kind === 'measured' && result.linkKbps).toBeLessThanOrEqual(400);
  });

  // A satellite path: a 700 ms minimum round trip, and a 90 kB burst that
  // arrives in one clump 800 ms after the FETCH was sent.
  const clump = (meter: ProbeMeter) => { for (let i = 0; i < 9; i++) meter.observeProbe(10_000, 800_000); };

  it('takes the path round trip out of a short burst\'s window', () => {
    const plain = new ProbeMeter(0), corrected = new ProbeMeter(0, 700_000);
    clump(plain); clump(corrected);
    expect(plain.result(1, 40_000)).toMatchObject({ lowerBound: true, durationUs: 800_000 });
    expect(corrected.result(1, 40_000)).toMatchObject({ lowerBound: true, bytes: 90_000, durationUs: 100_000,
      linkKbps: 90_000 * 8 / 100_000 * 1000 });
  });

  it('never cuts a corrected window below the minimum window, or below the uncorrected one', () => {
    // The round trip read larger than this request's: the window stops at minDurationUs.
    const long = new ProbeMeter(0, 790_000); clump(long);
    expect(long.result(1, 40_000)).toMatchObject({ durationUs: 40_000 });
    // A short path: the uncorrected window is already under minDurationUs.
    const lan = new ProbeMeter(0, 1_000);
    for (let i = 0; i < 9; i++) lan.observeProbe(10_000, 5_000);
    expect(lan.result(1, 40_000)).toMatchObject({ durationUs: 5_000 });
  });

  it('leaves a burst timed from its own first object alone', () => {
    const meter = new ProbeMeter(0, 700_000);
    meter.observeProbe(10_000, 750_000); meter.observeProbe(20_000, 850_000);
    expect(meter.result(1, 40_000)).toMatchObject({ lowerBound: false, bytes: 20_000, durationUs: 100_000 });
  });
});

function harness() {
  let now = 0;
  const clock = { now: () => now };
  const probe = new UpshiftProbe(clock);
  const verdicts: ProbeVerdict[] = [];
  let arrive!: (bytes: number) => void, end!: (ok: boolean, reason?: string, retryable?: boolean) => void;
  let cancels = 0;
  const start = (requiredKbps = 3_000, extra: { currentKbps?: number; pathRttUs?: number; minFirstByteUs?: number } = {}) => probe.start({
    request: { trackName: 'v', startGroup: 1n, startObject: 1n, endGroup: 1n, endObject: 20n }, requiredKbps, ...extra,
    // Like the transport, cancellation reports the local discard synchronously.
    issue: (_r, a, e) => { arrive = a; end = e; return { cancel: () => { cancels++; e(false, 'stream ended: local-discard'); } }; },
    onVerdict: v => verdicts.push(v),
  });
  return { probe, verdicts, start, advance: (us: number) => { now += us; }, arrive: (b: number) => arrive(b),
    end: (ok: boolean, reason?: string, retryable?: boolean) => end(ok, reason, retryable), cancels: () => cancels };
}

describe('UpshiftProbe', () => {
  it('decides early once the burst shows enough capacity, and cancels the rest', () => {
    const h = harness();
    h.start(3_000);
    h.arrive(1_000);
    // 10 Mbps for 100 ms: 125 kB.
    for (let i = 0; i < 10; i++) { h.advance(10_000); h.arrive(12_500); }
    expect(h.verdicts).toHaveLength(1);
    expect(h.verdicts[0]).toMatchObject({ upshift: true, result: { kind: 'measured', early: true } });
    expect(h.cancels()).toBe(1);
    expect(h.probe.probing).toBe(false);
  });

  it('gives up by decideByUs on a slow path and backs off exponentially', () => {
    const h = harness();
    h.start(3_000);
    h.arrive(1_000);
    for (let i = 0; i < 10; i++) { h.advance(10_000); h.arrive(500); } // 400 kbps
    expect(h.verdicts).toHaveLength(1);
    expect(h.verdicts[0]).toMatchObject({ upshift: false, result: { kind: 'inconclusive' } });
    expect(h.probe.due()).toBe(false);
    h.advance(DEFAULT_UPSHIFT_PROBE_OPTIONS.initialBackoffUs);
    expect(h.probe.due()).toBe(true);
    h.start(3_000); h.end(false);
    h.advance(DEFAULT_UPSHIFT_PROBE_OPTIONS.initialBackoffUs);
    expect(h.probe.due()).toBe(false); // doubled
    h.advance(DEFAULT_UPSHIFT_PROBE_OPTIONS.initialBackoffUs);
    expect(h.probe.due()).toBe(true);
  });

  it('fails a probe that gets no data by firstByteUs, on the next live object', () => {
    const h = harness();
    const { firstByteUs } = DEFAULT_UPSHIFT_PROBE_OPTIONS;
    h.start();
    // A full link: live media keeps arriving, the low-priority FETCH gets no turn.
    for (let t = 0; t + 33_000 <= firstByteUs; t += 33_000) { h.advance(33_000); h.probe.observeLive(5_000); }
    expect(h.verdicts).toEqual([]);
    h.advance(33_000); h.probe.observeLive(5_000);
    expect(h.verdicts[0]).toMatchObject({ upshift: false,
      result: { kind: 'failed', reason: `no probe data within ${firstByteUs / 1000} ms` } });
    expect(h.cancels()).toBe(1);
    expect(h.probe.probing).toBe(false);
    expect(h.probe.due()).toBe(false); // backed off
  });

  it('waits longer for a first object on a long path, up to the timeout', () => {
    const { firstByteRtts, timeoutUs } = DEFAULT_UPSHIFT_PROBE_OPTIONS;
    const h = harness();
    h.start(3_000, { pathRttUs: 700_000 });
    h.advance(1_500_000); h.probe.observeLive(5_000);
    expect(h.verdicts).toEqual([]); // the fixed second has passed, but not three round trips
    h.advance(700_000 * firstByteRtts - 1_500_000 + 1); h.probe.observeLive(5_000);
    expect(h.verdicts[0]).toMatchObject({ result: { kind: 'failed', reason: `no probe data within ${700 * firstByteRtts} ms` } });
    const capped = harness();
    capped.start(3_000, { pathRttUs: 2_000_000 });
    capped.advance(timeoutUs + 1); capped.probe.observeLive(5_000);
    expect(capped.verdicts[0]).toMatchObject({ result: { kind: 'failed', reason: 'timed out' } });
  });

  it('keeps the fixed first-byte wait on a short path', () => {
    const { firstByteUs } = DEFAULT_UPSHIFT_PROBE_OPTIONS;
    const h = harness();
    h.start(3_000, { pathRttUs: 50_000 });
    h.advance(firstByteUs + 1); h.probe.observeLive(5_000);
    expect(h.verdicts[0]).toMatchObject({ result: { kind: 'failed', reason: `no probe data within ${firstByteUs / 1000} ms` } });
  });

  it('lets a probe whose first object arrives before firstByteUs run on', () => {
    const h = harness();
    h.start();
    h.advance(DEFAULT_UPSHIFT_PROBE_OPTIONS.firstByteUs - 100_000);
    h.arrive(1_000);
    h.advance(200_000); h.probe.observeLive(5_000);
    expect(h.probe.probing || h.verdicts[0]?.result.kind !== 'failed').toBe(true);
  });

  it('times out a probe that never finishes', () => {
    const h = harness();
    h.start();
    h.arrive(1_000); // started, then stalls
    h.advance(DEFAULT_UPSHIFT_PROBE_OPTIONS.timeoutUs + 1);
    expect(h.probe.due()).toBe(false);
    expect(h.verdicts[0]).toMatchObject({ upshift: false, result: { kind: 'failed', reason: 'timed out' } });
    expect(h.cancels()).toBe(1);
  });

  it('retries a burst that ended too small to judge soon, without backing off', () => {
    const h = harness();
    const { smallRetryUs, maxSmallRetries, initialBackoffUs } = DEFAULT_UPSHIFT_PROBE_OPTIONS;
    // The whole requested range arrives within 10 ms: a lower bound below the target.
    const smallBurst = () => { h.start(30_000); h.arrive(1_000); h.advance(5_000); h.arrive(4_000); h.advance(5_000); h.arrive(4_000); h.end(true); };
    for (let i = 0; i < maxSmallRetries; i++) {
      smallBurst();
      expect(h.verdicts.at(-1)).toMatchObject({ upshift: false, retryLarger: true, result: { kind: 'measured', lowerBound: true } });
      expect(h.probe.wantsLarger).toBe(true);
      h.advance(smallRetryUs - 1);
      expect(h.probe.due()).toBe(false);
      h.advance(1);
      expect(h.probe.due()).toBe(true);
    }
    // Out of retries: back off as usual, at the initial (undoubled) backoff.
    smallBurst();
    expect(h.verdicts.at(-1)).toMatchObject({ upshift: false, retryLarger: false });
    expect(h.probe.wantsLarger).toBe(false);
    h.advance(initialBackoffUs - 1);
    expect(h.probe.due()).toBe(false);
    h.advance(1);
    expect(h.probe.due()).toBe(true);
  });

  it('a too-small burst that still shows enough capacity upshifts', () => {
    const h = harness();
    h.start(300);
    h.arrive(1_000); h.advance(5_000); h.arrive(8_000); h.advance(5_000); h.arrive(8_000); h.end(true);
    expect(h.verdicts[0]).toMatchObject({ upshift: true, result: { kind: 'measured', lowerBound: true } });
    expect(h.probe.wantsLarger).toBe(false);
  });

  it('a slow burst cut at decideByUs is evidence, not a small request: it backs off', () => {
    const h = harness();
    h.start(3_000);
    h.arrive(1_000);
    for (let i = 0; i < 10; i++) { h.advance(10_000); h.arrive(500); }
    expect(h.verdicts[0]).toMatchObject({ upshift: false, retryLarger: false });
    expect(h.probe.wantsLarger).toBe(false);
    h.advance(DEFAULT_UPSHIFT_PROBE_OPTIONS.smallRetryUs);
    expect(h.probe.due()).toBe(false);
  });

  it.each([
    ['below the current rate', 2_000, true],
    ['above the current rate', 1_000, false],
    ['without a current rate', undefined, false],
  ] as const)('a full measurement %s is retried after the first backoff', (_name, currentKbps, below) => {
    const { initialBackoffUs, maxBackoffUs } = DEFAULT_UPSHIFT_PROBE_OPTIONS;
    const h = harness();
    h.start(3_000, currentKbps === undefined ? {} : { currentKbps });
    h.arrive(1_000);
    for (let i = 0; i < 10; i++) { h.advance(10_000); h.arrive(2_000); } // 1600 kbps, cut at decideByUs
    expect(h.verdicts[0]).toMatchObject({ upshift: false, retryLarger: false,
      result: { kind: 'measured', lowerBound: false }, nextProbeInUs: initialBackoffUs });
    expect((h.verdicts[0] as { belowCurrent?: boolean }).belowCurrent === true).toBe(below);
    // A later downshift starts the schedule over.
    h.probe.resetBackoff();
    h.advance(maxBackoffUs);
    h.start(3_000); h.end(false);
    expect(h.verdicts[1]).toMatchObject({ nextProbeInUs: initialBackoffUs });
  });

  it('repeated low readings double the backoff to 30 s, and no further', () => {
    const h = harness();
    for (const nextProbeInUs of [10_000_000, 20_000_000, 30_000_000, 30_000_000]) {
      h.start(3_000, { currentKbps: 2_000 });
      h.arrive(1_000);
      for (let i = 0; i < 10; i++) { h.advance(10_000); h.arrive(2_000); }
      expect(h.verdicts.at(-1)).toMatchObject({ belowCurrent: true, nextProbeInUs });
      h.advance(nextProbeInUs - 1);
      expect(h.probe.due()).toBe(false);
      h.advance(1);
      expect(h.probe.due()).toBe(true);
    }
  });

  it('a lower bound below the current rate is not a full measurement', () => {
    const { smallRetryUs } = DEFAULT_UPSHIFT_PROBE_OPTIONS;
    const h = harness();
    h.start(3_000, { currentKbps: 2_000 });
    // Too fast to time from its own first object, and slow from the send: about 90 kb/s.
    h.advance(900_000); h.arrive(1_000); h.advance(1_000); h.arrive(9_000); h.end(true);
    expect(h.verdicts[0]).toMatchObject({ retryLarger: true, result: { lowerBound: true }, nextProbeInUs: smallRetryUs });
    expect((h.verdicts[0] as { belowCurrent?: boolean }).belowCurrent).toBeUndefined();
  });

  it('a retryable failure (an unavailable range) is retried soon as inconclusive', () => {
    const h = harness();
    h.start();
    h.end(false, 'previous group unavailable', true);
    expect(h.verdicts[0]).toMatchObject({ upshift: false, retryLarger: true,
      result: { kind: 'inconclusive', reason: 'previous group unavailable' } });
    h.advance(DEFAULT_UPSHIFT_PROBE_OPTIONS.smallRetryUs);
    expect(h.probe.due()).toBe(true);
  });

  /**
   * A sender whose window doubles each round trip on an otherwise fast link:
   * `windows` of 5 kB objects, 1 ms apart, one window per round trip.
   */
  const ramp = (h: ReturnType<typeof harness>, rttMs: number, windows: readonly number[], end = true) => {
    h.advance(rttMs * 1000);
    for (const objects of windows) {
      for (let i = 0; i < objects && h.probe.probing; i++) { h.arrive(5_000); h.advance(1_000); }
      for (let ms = objects; ms < rttMs && h.probe.probing && objects !== windows.at(-1); ms++) { h.advance(1_000); h.probe.observeLive(0); }
    }
    if (end && h.probe.probing) h.end(true);
  };

  it.each([['reported', 159_000], ['unreported', undefined]] as const)(
    'on a long path sees past the first window before refusing (round trip %s)', (_name, pathRttUs) => {
      const h = harness();
      h.start(1_500, pathRttUs === undefined ? {} : { pathRttUs });
      // 1.95 Mb/s needed. The first window alone is 20 kB: about 1 Mb/s over its round trip.
      ramp(h, 159, [4, 8, 16]);
      expect(h.verdicts).toHaveLength(1);
      expect(h.verdicts[0]).toMatchObject({ upshift: true });
    });

  /**
   * On a 160 ms path, `rounds` of evenly spaced bytes: the probe's, and the
   * live media's beside it. A held round delivers nothing until its end.
   */
  const paced = (h: ReturnType<typeof harness>, rounds: readonly (readonly [probe: number, live: number])[]) => {
    for (const [probe, live] of rounds) {
      for (let i = 0; i < 16 && h.probe.probing; i++) { h.advance(10_000); if (live) h.probe.observeLive(live / 16); if (probe && h.probe.probing) h.arrive(probe / 16); }
    }
  };

  // Shapes seen on real 1 and 2 Mb/s links at 160 ms: little arrives for about
  // a round trip, then what was held back comes at once.
  it.each([
    ['1 Mb/s, one round held', 1_296, 696, [[5_000, 5_000], [0, 1_700], [21_000, 14_000]]],
    ['2 Mb/s, one round held', 2_596, 1_296, [[15_000, 13_700], [0, 2_500], [36_000, 36_000], [12_000, 26_000]]],
    ['2 Mb/s, the probe alone held', 2_596, 1_296, [[4_000, 26_000], [0, 31_000], [46_000, 26_000]]],
  ] as const)('on a long path held-back data released at once is not capacity: %s', (_name, requiredKbps, currentKbps, rounds) => {
    const h = harness();
    h.start(requiredKbps, { currentKbps, pathRttUs: 160_000 });
    h.advance(160_000); h.arrive(1_000);
    paced(h, rounds);
    if (h.probe.probing) h.end(true);
    expect(h.verdicts).toHaveLength(1);
    expect(h.verdicts[0]).toMatchObject({ upshift: false });
  });

  it('on a long path counts from when the first object was due, not when a held one arrived', () => {
    const held = harness(), prompt = harness();
    for (const [h, waitUs] of [[held, 480_000], [prompt, 160_000]] as const) {
      h.start(2_596, { minFirstByteUs: 160_000 });
      h.advance(waitUs); h.arrive(5_000);
      // 60 kB at once, then 2 Mb/s: two round trips' worth had been held back.
      for (let i = 0; i < 12; i++) h.arrive(5_000);
      for (let i = 0; i < 40 && h.probe.probing; i++) { h.advance(10_000); h.arrive(2_500); }
    }
    expect(held.verdicts[0]).toMatchObject({ upshift: false });
    expect(prompt.verdicts[0]).toMatchObject({ upshift: true });
  });

  it('on a long path retries larger when the burst ends while the sender is still speeding up', () => {
    const h = harness();
    h.start(6_000, { pathRttUs: 159_000 });
    ramp(h, 159, [4, 8]);
    expect(h.verdicts[0]).toMatchObject({ upshift: false, retryLarger: true, nextProbeInUs: DEFAULT_UPSHIFT_PROBE_OPTIONS.smallRetryUs });
  });

  it('on a long path a steady rate below the target is evidence: it backs off', () => {
    const cut = harness(), ended = harness();
    for (const h of [cut, ended]) { h.start(3_000, { pathRttUs: 159_000 }); h.advance(159_000); }
    // 2 Mb/s, evenly.
    for (let i = 0; i < 40 && cut.probe.probing; i++) { cut.arrive(5_000); cut.advance(20_000); }
    for (let i = 0; i < 10; i++) { ended.arrive(5_000); ended.advance(20_000); }
    ended.end(true);
    for (const h of [cut, ended]) {
      expect(h.verdicts[0]).toMatchObject({ upshift: false, retryLarger: false, nextProbeInUs: DEFAULT_UPSHIFT_PROBE_OPTIONS.initialBackoffUs });
      expect(h.verdicts[0]!.estimateKbps).toBeLessThan(2_300);
    }
  });

  it('on a long path retries a near miss soon, twice, then backs off without having doubled', () => {
    const { smallRetryUs, maxNearRetries, initialBackoffUs } = DEFAULT_UPSHIFT_PROBE_OPTIONS;
    const h = harness();
    // A flat 57 kB window per 160 ms round trip: 2.85 Mb/s, where 3.9 is asked for.
    const flat = (requiredKbps: number) => {
      h.start(requiredKbps, { pathRttUs: 160_000 });
      h.advance(160_000);
      for (let i = 0; i < 60 && h.probe.probing; i++) { h.arrive(5_700); h.advance(16_000); }
      h.advance(h.verdicts.at(-1)!.upshift ? 0 : (h.verdicts.at(-1) as { nextProbeInUs: number }).nextProbeInUs);
      return h.verdicts.at(-1);
    };
    for (let i = 0; i < maxNearRetries; i++) expect(flat(3_000)).toMatchObject({ upshift: false, retryLarger: false, nextProbeInUs: smallRetryUs });
    expect(flat(3_000)).toMatchObject({ upshift: false, nextProbeInUs: initialBackoffUs });
    // Well short of the bitrate itself: evidence of a slow link.
    h.probe.resetBackoff();
    expect(flat(4_000)).toMatchObject({ upshift: false, nextProbeInUs: initialBackoffUs });
    expect(h.verdicts[0]!.arrival).toMatch(/^57000\/57000\/\d+ B per 160 ms, longest pause 16 ms$/);
  });

  it('on a short path a near miss backs off as before', () => {
    const h = harness();
    h.start(3_000, { pathRttUs: 20_000 });
    h.advance(20_000);
    for (let i = 0; i < 20 && h.probe.probing; i++) { h.arrive(3_600); h.advance(10_000); }
    expect(h.verdicts[0]).toMatchObject({ upshift: false, nextProbeInUs: DEFAULT_UPSHIFT_PROBE_OPTIONS.initialBackoffUs });
  });

  it('takes the shortest first-object wait as the round trip when none is reported', () => {
    const h = harness();
    // Queueing holds this probe's first object for 400 ms; an earlier one took 30 ms.
    h.start(3_000, { minFirstByteUs: 30_000 });
    h.advance(400_000);
    for (let i = 0; i < 11; i++) { h.arrive(2_000); h.advance(10_000); }
    expect(h.verdicts[0]).toMatchObject({ upshift: false, retryLarger: false, result: { durationUs: 100_000 } });
  });

  it('abort leaves no verdict and ignores late arrivals', () => {
    const h = harness();
    h.start();
    h.probe.abort();
    h.arrive(10_000); h.end(true);
    expect(h.verdicts).toEqual([]);
    expect(h.cancels()).toBe(1);
  });
});
