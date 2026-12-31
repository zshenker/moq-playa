/**
 * Capacity probing for ABR upshift.
 *
 * Live MoQ delivery is source-paced: a relay forwards each object when the
 * publisher produces it, so the receive rate of a live subscription is the
 * encoding rate of the rung being played, whatever the link could carry. A
 * throughput estimate built from live media therefore can never justify a
 * step up. The only way to learn about spare capacity is to send more than
 * the source produces and watch how fast it arrives.
 *
 * A probe is one standalone FETCH, at low subscriber priority, of objects
 * the relay already holds: the part of the current group published so far.
 * Those objects are already cached, so the relay
 * sends them as fast as the path allows; at low priority they take only
 * capacity the live media leaves idle. While the burst is arriving the path
 * is saturated, so everything received in that window (probe and live
 * media, audio included), measured from the first probe object to exclude the request round
 * trip, estimates the path's capacity.
 *
 * This module owns the measurement and the probing schedule. It issues no
 * requests itself: the player supplies `issue`, so the probe stays testable
 * without a transport.
 *
 * @module
 */

/** The outcome of a finished probe. */
export type ProbeResult =
  | {
    readonly kind: 'measured'; readonly linkKbps: number; readonly bytes: number; readonly durationUs: number; readonly early: boolean;
    /** The burst ended inside the minimum window: `linkKbps` is a lower bound. */
    readonly lowerBound: boolean;
  }
  | { readonly kind: 'inconclusive'; readonly reason: string }
  | { readonly kind: 'failed'; readonly reason: string };

/**
 * Bytes-over-time while a probe burst is arriving. The first probe object
 * starts the window and its bytes are excluded: they paid for the request
 * round trip. Live media arriving inside the window counts too: while the
 * probe still has data queued the path is saturated, so probe plus live is
 * the path's rate whether or not the relay honoured the probe's priority.
 */
export class ProbeMeter {
  private firstUs: number | null = null;
  private firstBytes = 0;
  private lastUs = 0;
  private bytes = 0;
  private objects = 0;
  /** The longest wait between two probe objects. */
  private longestGapUs = 0;
  /** Everything counted in `bytes`, in arrival order. */
  private readonly arrivals: { atUs: number; bytes: number }[] = [];

  /**
   * @param sentUs When the FETCH was sent, if known: anchors the lower bound.
   * @param pathRttUs The connection's minimum round-trip time, if known: the
   *   part of the lower bound's window spent on propagation, not on the burst.
   */
  constructor(private readonly sentUs?: number, private readonly pathRttUs?: number) {}

  observeProbe(bytes: number, atUs: number): void {
    this.objects++;
    if (this.firstUs !== null) this.longestGapUs = Math.max(this.longestGapUs, atUs - this.lastUs);
    if (this.firstUs === null) { this.firstUs = atUs; this.lastUs = atUs; this.firstBytes = bytes; return; }
    this.lastUs = Math.max(this.lastUs, atUs);
    this.bytes += bytes;
    this.arrivals.push({ atUs, bytes });
  }

  /** Live media bytes; ignored before the first probe object. */
  observeLive(bytes: number, atUs: number): void {
    if (this.firstUs === null || atUs < this.firstUs) return;
    this.bytes += bytes;
    this.arrivals.push({ atUs, bytes });
  }

  /** From sending the FETCH to its first object: at least one round trip. */
  get firstByteDelayUs(): number | null {
    return this.firstUs === null || this.sentUs === undefined ? null : this.firstUs - this.sentUs;
  }

  /** When the last probe object arrived. */
  get lastProbeUs(): number { return this.lastUs; }

  private bytesIn(fromUs: number, toUs: number): number {
    let total = 0;
    for (const a of this.arrivals) if (a.atUs > fromUs && a.atUs <= toUs) total += a.bytes;
    return total;
  }

  /**
   * The lower of the rates over the last two windows of `windowUs`, once the
   * burst has run that long. A sender opens its window over the first round
   * trips, so on a long path the average since the first object understates
   * what it has reached by the end.
   *
   * One window alone proves nothing: data held back on the way (a loss, a
   * paused queue) arrives together when released, and a window that catches
   * the release reads far above the path's rate. The path cannot keep that up,
   * so the window before or after it reads no more than the path carries.
   * Each window's first arrival is left out: part of it may have crossed
   * before the window opened.
   */
  sustained(minBytes: number, windowUs: number, endUs: number, early: boolean): ProbeResult | null {
    if (this.firstUs === null || this.objects < 2 || endUs - this.firstUs < 2 * windowUs) return null;
    const over = (toUs: number) => {
      const first = this.arrivals.find(a => a.atUs > toUs - windowUs && a.atUs <= toUs);
      return this.bytesIn(toUs - windowUs, toUs) - (first?.bytes ?? 0);
    };
    const bytes = Math.min(over(endUs), over(endUs - windowUs));
    return bytes < minBytes ? null
      : { kind: 'measured', linkKbps: (bytes * 8) / windowUs * 1000, bytes, durationUs: windowUs, early, lowerBound: false };
  }

  /**
   * Whether the burst paused as a sender waiting for acknowledgements does: a
   * gap of a good part of a round trip, far longer than its usual spacing. A
   * burst held back by the link itself arrives evenly.
   */
  paused(roundUs: number): boolean {
    if (this.firstUs === null || this.objects < 3) return false;
    const usualUs = (this.lastUs - this.firstUs) / (this.objects - 1);
    return this.longestGapUs >= roundUs / 4 && this.longestGapUs >= 3 * usualUs;
  }

  /** Bytes per round trip since the first object, and the longest pause (diagnostics). */
  rounds(roundUs: number): string {
    if (this.firstUs === null || !(roundUs > 0)) return '';
    const endUs = this.arrivals.at(-1)?.atUs ?? this.firstUs, sums: number[] = [];
    for (let from = this.firstUs; from < endUs && sums.length < 16; from += roundUs) sums.push(this.bytesIn(from, from + roundUs));
    return `${sums.join('/')} B per ${Math.round(roundUs / 1000)} ms, longest pause ${Math.round(this.longestGapUs / 1000)} ms`;
  }

  /** Whether the last round trip delivered clearly more than the one before it, once there are two. */
  speedingUp(roundUs: number, growth: number, endUs: number): boolean {
    if (this.firstUs === null || endUs - this.firstUs < 2 * roundUs) return false;
    const last = this.bytesIn(endUs - roundUs, endUs), before = this.bytesIn(endUs - 2 * roundUs, endUs - roundUs);
    return last > 0 && last >= before * growth;
  }

  /** Time since the first probe object, or null before it. */
  elapsedUs(nowUs: number): number | null { return this.firstUs === null ? null : nowUs - this.firstUs; }

  /**
   * Ends the window at the last probe object (the probe's FIN).
   *
   * A burst that arrives inside `minDurationUs` cannot be timed from its own
   * first object: clock resolution and callback batching (a busy main thread
   * handling objects that trickled in over far longer) can collapse the span
   * to nothing. Such a burst is scored as a lower bound instead: every byte,
   * the first object's too, over the time from sending the FETCH to its last
   * object. Both stamps err the safe way (sent no later, received no
   * earlier), so the round trip makes the bound conservative but never
   * optimistic. Without a send time it falls back to `minDurationUs`.
   *
   * On a long path that round trip is most of the window: at 700 ms a 90 kB
   * burst can never score above about 1 Mb/s, whatever the link carries. With
   * the connection's minimum round-trip time known, it is taken out. The
   * burst crossed the bottleneck no earlier than the request's one-way trip
   * after sending and no later than the response's one-way trip before its
   * last object arrived, and the minimum round trip is no longer than those
   * two together, so the bound still never overstates the link. It is not
   * cut below `minDurationUs`, or below the uncorrected window if that is
   * shorter.
   */
  result(minBytes: number, minDurationUs: number, early = false, endUs?: number): ProbeResult {
    if (this.firstUs === null || this.objects < 2) return { kind: 'inconclusive', reason: 'too few objects' };
    if (this.bytes < minBytes) return { kind: 'inconclusive', reason: `only ${this.bytes} bytes` };
    const endAt = endUs ?? this.lastUs, spanUs = endAt - this.firstUs;
    if (spanUs >= minDurationUs) {
      return { kind: 'measured', linkKbps: (this.bytes * 8) / spanUs * 1000, bytes: this.bytes, durationUs: spanUs, early, lowerBound: false };
    }
    const bytes = this.bytes + this.firstBytes;
    const sinceSentUs = this.sentUs === undefined ? null : endAt - this.sentUs;
    const durationUs = sinceSentUs === null ? minDurationUs
      : this.pathRttUs !== undefined && this.pathRttUs > 0
        ? Math.max(sinceSentUs - this.pathRttUs, Math.min(sinceSentUs, minDurationUs), 1_000)
        : Math.max(sinceSentUs, 1_000);
    return { kind: 'measured', linkKbps: (bytes * 8) / durationUs * 1000, bytes, durationUs, early, lowerBound: true };
  }
}

export interface UpshiftProbeOptions {
  /** Required estimated capacity as a multiple of the bitrate the step needs. */
  readonly headroom: number;
  /** First retry delay after a probe that did not justify an upshift. */
  readonly initialBackoffUs: number;
  /** Longest retry delay: also about how long a recovered link can go unnoticed. */
  readonly maxBackoffUs: number;
  /** Abandon a probe that has not finished in this long. */
  readonly timeoutUs: number;
  /**
   * A probe with no object by this long after its request found no spare
   * capacity: on a full link a low-priority FETCH gets no turn at all.
   * It fails then, rather than holding the delivery-lag signal off until
   * `timeoutUs`. With the path's round-trip time known, the wait is at least
   * `firstByteRtts` round trips (never past `timeoutUs`): on a long path the
   * first object cannot arrive within a fixed second even on an idle link.
   */
  readonly firstByteUs: number;
  readonly firstByteRtts: number;
  readonly minBytes: number;
  readonly minDurationUs: number;
  /**
   * Decide before the burst ends: with enough capacity shown once this long
   * has passed, and either way at `decideByUs`. The rest is cancelled, which
   * bounds how long a relay that ignores the probe's low priority can hold
   * live media behind it. On a path whose round trip is long against
   * `decideByUs`, a refusal waits for `decideByRtts` round trips instead: the
   * first one shows only the sender's opening window. While each round trip
   * still delivers `rampGrowth` times the one before, it waits up to
   * `rampRtts`.
   */
  readonly earlyUpshiftUs: number;
  readonly decideByUs: number;
  readonly decideByRtts: number;
  readonly rampRtts: number;
  readonly rampGrowth: number;
  /**
   * Without a known round-trip time, the shortest wait for a first object
   * stands in for it, up to this: that wait also holds any queueing.
   */
  readonly maxAssumedRttUs: number;
  /**
   * A burst that ended on its own with too little data to time (a lower bound
   * below the target, or too few bytes) says nothing about the link, only
   * that the request was small. Nor does one refused while the sender was
   * still speeding up, or a burst on a long path that ended while it was. Probe again after this long, with a larger
   * request, instead of backing off.
   */
  readonly smallRetryUs: number;
  /** Consecutive small bursts retried before backing off as usual. */
  readonly maxSmallRetries: number;
  /**
   * On a long path a sender that congestion has just slowed keeps a small
   * window for a while: each round trip brings the same amount, whatever the
   * link carries, which reads as a slow link. A refusal that still showed
   * this much of the bitrate the step needs, before headroom, is therefore
   * retried after `smallRetryUs`, up to `maxNearRetries` times in a row. A
   * link that is really short usually reads lower and backs off as usual.
   */
  readonly nearShare: number;
  readonly maxNearRetries: number;
}

export const DEFAULT_UPSHIFT_PROBE_OPTIONS: UpshiftProbeOptions = {
  headroom: 1.3,
  initialBackoffUs: 10_000_000,
  maxBackoffUs: 30_000_000,
  timeoutUs: 4_000_000,
  // An unloaded path answers in about one round trip.
  firstByteUs: 1_000_000,
  firstByteRtts: 3,
  // A low rung's partial group can be only ~15 kB; a whole range arriving
  // inside minDurationUs is scored as a lower bound over that window.
  minBytes: 8_000,
  minDurationUs: 40_000,
  earlyUpshiftUs: 100_000,
  decideByUs: 100_000,
  // Half a round trip past the third round's arrival, so each round falls
  // whole into one of the windows compared.
  decideByRtts: 2.5,
  rampRtts: 4.5,
  rampGrowth: 1.25,
  maxAssumedRttUs: 500_000,
  smallRetryUs: 3_000_000,
  maxSmallRetries: 2,
  nearShare: 0.9,
  maxNearRetries: 2,
};

/** What a probe asks the player to request: one exact range of one track. */
export interface ProbeRequest {
  readonly trackName: string;
  readonly startGroup: bigint;
  readonly startObject: bigint;
  readonly endGroup: bigint;
  /** Exclusive; 0 requests the whole end group. */
  readonly endObject: bigint;
}

/** A started request, cancelled when the probe decides early or is abandoned. */
export interface ProbeHandle {
  cancel(): void;
}

/** One verdict: step up to `targetTrack`, or stay. */
export type ProbeVerdict = { /** How the burst arrived, for the log. */ readonly arrival?: string } & (
  | { readonly upshift: true; readonly estimateKbps: number; readonly result: ProbeResult }
  | { readonly upshift: false; readonly estimateKbps: number | null; readonly result: ProbeResult;
    /** The burst was too small to judge; the next probe follows soon and should ask for more. */
    readonly retryLarger: boolean;
    /** A full measurement below the rate already being played (for diagnostics; it backs off like any other). */
    readonly belowCurrent?: boolean;
    /** How long until the next probe may start. */
    readonly nextProbeInUs: number });

/**
 * Probing schedule: at most one probe in flight, exponential backoff after a
 * probe that fails or shows too little capacity, reset after an upshift or
 * a downshift.
 */
export class UpshiftProbe {
  private inFlight: { id: number; meter: ProbeMeter; startedUs: number; handle: ProbeHandle | null;
    requiredKbps: number; currentKbps: number | undefined; firstByteUs: number;
    pathRttUs: number | undefined; minFirstByteUs: number | undefined;
    onVerdict: (v: ProbeVerdict) => void } | null = null;
  private nextProbeUs = 0;
  private backoffUs: number;
  private seq = 0;
  private smallStreak = 0;
  private nearStreak = 0;
  /** Verdicts so far, newest last (diagnostics and tests). */
  readonly history: Array<ProbeVerdict & { atUs: number }> = [];

  constructor(private readonly clock: { now(): number }, readonly options: UpshiftProbeOptions = DEFAULT_UPSHIFT_PROBE_OPTIONS) {
    this.backoffUs = options.initialBackoffUs;
  }

  get probing(): boolean { return this.inFlight !== null; }

  /** The last probe was too small to judge: request a larger range next. */
  get wantsLarger(): boolean { return this.smallStreak > 0; }

  /** True when no probe is running and the backoff has elapsed. */
  due(): boolean {
    this.expire();
    return this.inFlight === null && this.clock.now() >= this.nextProbeUs;
  }

  /** Delay the next probe by at least `delayUs` (e.g. after any switch). */
  defer(delayUs: number): void {
    this.nextProbeUs = Math.max(this.nextProbeUs, this.clock.now() + delayUs);
  }

  /** Start the schedule over with the next probe at `atUs`, sooner or later than it was. */
  restartAt(atUs: number): void { this.resetBackoff(); this.nextProbeUs = atUs; }

  /** A downshift or upshift starts the schedule over. */
  resetBackoff(): void { this.backoffUs = this.options.initialBackoffUs; this.smallStreak = 0; this.nearStreak = 0; }

  /**
   * Start a probe. `issue` sends the request and returns a handle; it reports
   * object arrivals through `arrive` and the stream's end through `end`.
   * `end(false, reason, true)` marks a failure that says nothing about the
   * link (e.g. the relay refused that range): it is retried soon.
   */
  start(params: {
    request: ProbeRequest;
    /** Total bitrate the step needs: the next video rung plus any audio. */
    requiredKbps: number;
    /** Total bitrate being played now (video plus audio), if known. */
    currentKbps?: number;
    /** The connection's minimum round-trip time, if known. */
    pathRttUs?: number;
    /** The shortest first-object wait of earlier probes on this connection, if any. */
    minFirstByteUs?: number;
    issue: (request: ProbeRequest, arrive: (bytes: number) => void, end: (ok: boolean, reason?: string, retryable?: boolean) => void) => ProbeHandle;
    onVerdict: (verdict: ProbeVerdict) => void;
  }): void {
    if (this.inFlight) return;
    const id = ++this.seq;
    const startedUs = this.clock.now();
    const rtt = params.pathRttUs !== undefined && params.pathRttUs > 0 ? params.pathRttUs : undefined;
    const firstByteUs = rtt === undefined ? this.options.firstByteUs
      : Math.min(this.options.timeoutUs, Math.max(this.options.firstByteUs, rtt * this.options.firstByteRtts));
    const state = { id, meter: new ProbeMeter(startedUs, rtt), startedUs, handle: null as ProbeHandle | null,
      requiredKbps: params.requiredKbps, currentKbps: params.currentKbps, firstByteUs,
      pathRttUs: rtt, minFirstByteUs: params.minFirstByteUs, onVerdict: params.onVerdict };
    this.inFlight = state;
    const current = () => this.inFlight?.id === id;
    try {
      state.handle = params.issue(params.request,
        bytes => { if (current()) { state.meter.observeProbe(bytes, this.clock.now()); this.decideEarly(); } },
        (ok, reason, retryable) => {
          if (!current()) return;
          if (!ok && retryable) { this.finish({ kind: 'inconclusive', reason: reason ?? 'range unavailable' }, true); return; }
          // A burst that finished on its own was limited by what was requested,
          // not by the link: if it was too small to judge, ask for more.
          this.finish(ok ? this.measure(state, state.meter.lastProbeUs, false)
            : { kind: 'failed', reason: reason ?? 'stream did not finish' }, ok);
        });
    } catch (error) {
      if (current()) this.finish({ kind: 'failed', reason: error instanceof Error ? error.message : String(error) });
    }
  }

  /** Live media bytes that arrived while the probe runs. */
  observeLive(bytes: number): void {
    const state = this.inFlight;
    if (!state) return;
    state.meter.observeLive(bytes, this.clock.now());
    this.expire();
    this.decideEarly();
  }

  /** The round trip the running probe's burst is paced by: the path's own, or the best estimate of it. */
  private roundUs(state: NonNullable<UpshiftProbe['inFlight']>): number {
    if (state.pathRttUs !== undefined) return state.pathRttUs;
    return Math.min(state.meter.firstByteDelayUs ?? Infinity, state.minFirstByteUs ?? Infinity, this.options.maxAssumedRttUs);
  }

  /** Whether the first `decideByUs` is too short to see past the sender's opening window. */
  private longPath(state: NonNullable<UpshiftProbe['inFlight']>): boolean {
    return this.roundUs(state) * this.options.decideByRtts > this.options.decideByUs;
  }

  /**
   * The burst up to `endUs`: its average, or on a long path the rate its last
   * two round trips both reached, where that shows more.
   *
   * On a long path the average counts from when the first object was due, one
   * round trip after the request. A first object held back past that arrives
   * with everything queued behind it, which would otherwise count as sent in
   * no time.
   */
  private measure(state: NonNullable<UpshiftProbe['inFlight']>, endUs: number, early: boolean): ProbeResult {
    const { minBytes, minDurationUs, decideByUs } = this.options;
    const whole = state.meter.result(minBytes, minDurationUs, early, endUs);
    if (!this.longPath(state)) return whole;
    const roundUs = this.roundUs(state);
    const sustained = state.meter.sustained(minBytes, Math.max(roundUs, decideByUs), endUs, early);
    // A lower bound already counts from the request.
    if (whole.kind !== 'measured' || whole.lowerBound) return sustained ?? whole;
    const durationUs = whole.durationUs + Math.max(0, (state.meter.firstByteDelayUs ?? 0) - roundUs);
    const average: ProbeResult = { ...whole, durationUs, linkKbps: (whole.bytes * 8) / durationUs * 1000 };
    return sustained?.kind === 'measured' && sustained.linkKbps > average.linkKbps ? sustained : average;
  }

  private decideEarly(): void {
    const state = this.inFlight;
    if (!state) return;
    const { earlyUpshiftUs, decideByUs, decideByRtts, rampRtts, rampGrowth, headroom } = this.options;
    const now = this.clock.now(), elapsed = state.meter.elapsedUs(now);
    if (elapsed === null || elapsed < earlyUpshiftUs) return;
    const result = this.measure(state, now, true);
    const enough = result.kind === 'measured' && result.linkKbps >= state.requiredKbps * headroom;
    let speedingUp = false;
    if (!enough) {
      const roundUs = this.roundUs(state);
      if (elapsed < Math.max(decideByUs, roundUs * decideByRtts)) return;
      // On a short path the window has long opened by decideByUs.
      speedingUp = this.longPath(state) && state.meter.speedingUp(roundUs, rampGrowth, now);
      if (speedingUp && elapsed < roundUs * rampRtts) return;
    }
    // Settle first: cancelling can report the stream's local discard
    // synchronously, which must not overwrite this verdict.
    this.finish(result, false, speedingUp);
    state.handle?.cancel();
  }

  /** Whether a finished burst was over before a long path's sender could reach its rate. */
  private endedOpening(state: NonNullable<UpshiftProbe['inFlight']>): boolean {
    if (!this.longPath(state)) return false;
    const roundUs = this.roundUs(state);
    return state.meter.paused(roundUs) || state.meter.speedingUp(roundUs, this.options.rampGrowth, state.meter.lastProbeUs);
  }

  /** Abandon the running probe without a verdict (e.g. a switch started). */
  abort(): void {
    const state = this.inFlight;
    if (!state) return;
    this.inFlight = null;
    state.handle?.cancel();
  }

  private expire(): void {
    const state = this.inFlight;
    if (!state) return;
    const now = this.clock.now(), waitedUs = now - state.startedUs;
    const reason = waitedUs > this.options.timeoutUs ? 'timed out'
      : state.meter.elapsedUs(now) === null && waitedUs > state.firstByteUs
        ? `no probe data within ${Math.round(state.firstByteUs / 1000)} ms` : null;
    if (reason === null) return;
    this.finish({ kind: 'failed', reason });
    state.handle?.cancel();
  }

  /**
   * @param supplyLimited The burst ended because the request ran out, not because of a deadline.
   * @param speedingUp The sender had not reached its rate when the burst was cut.
   */
  private finish(result: ProbeResult, supplyLimited = false, speedingUp = false): void {
    const state = this.inFlight;
    if (!state) return;
    this.inFlight = null;
    const now = this.clock.now();
    const enough = result.kind === 'measured' && result.linkKbps >= state.requiredKbps * this.options.headroom;
    const small = !enough && (speedingUp || supplyLimited
      && (result.kind === 'inconclusive' || (result.kind === 'measured' && (result.lowerBound || this.endedOpening(state)))));
    const retryLarger = small && this.smallStreak < this.options.maxSmallRetries;
    // One such reading can be a brief dip in a short window, so it says no more
    // about the link than any other failed probe.
    const belowCurrent = !enough && !retryLarger && result.kind === 'measured' && !result.lowerBound
      && state.currentKbps !== undefined && state.currentKbps > 0 && result.linkKbps < state.currentKbps;
    if (enough) {
      this.backoffUs = this.options.initialBackoffUs;
      this.smallStreak = 0;
      this.nearStreak = 0;
    } else if (retryLarger) {
      // Not evidence about the link: neither back off nor double the backoff.
      this.smallStreak++;
      this.nextProbeUs = now + this.options.smallRetryUs;
    } else if (this.longPath(state) && this.nearStreak < this.options.maxNearRetries
        && result.kind === 'measured' && result.linkKbps >= state.requiredKbps * this.options.nearShare) {
      this.nearStreak++;
      this.smallStreak = 0;
      this.nextProbeUs = now + this.options.smallRetryUs;
    } else {
      this.smallStreak = 0;
      this.nearStreak = 0;
      this.nextProbeUs = now + this.backoffUs;
      this.backoffUs = Math.min(this.backoffUs * 2, this.options.maxBackoffUs);
    }
    const nextProbeInUs = Math.max(0, this.nextProbeUs - now);
    let verdict: ProbeVerdict;
    if (result.kind === 'measured') {
      verdict = enough
        ? { upshift: true, estimateKbps: result.linkKbps, result }
        : { upshift: false, estimateKbps: result.linkKbps, result, retryLarger, nextProbeInUs, ...(belowCurrent ? { belowCurrent } : {}) };
    } else {
      verdict = { upshift: false, estimateKbps: null, result, retryLarger, nextProbeInUs };
    }
    const arrival = state.meter.rounds(this.roundUs(state));
    if (arrival) verdict = { ...verdict, arrival };
    this.history.push({ ...verdict, atUs: now });
    if (this.history.length > 32) this.history.shift();
    state.onVerdict(verdict);
  }
}
