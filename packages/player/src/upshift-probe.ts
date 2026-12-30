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

  /**
   * @param sentUs When the FETCH was sent, if known: anchors the lower bound.
   * @param pathRttUs The connection's minimum round-trip time, if known: the
   *   part of the lower bound's window spent on propagation, not on the burst.
   */
  constructor(private readonly sentUs?: number, private readonly pathRttUs?: number) {}

  observeProbe(bytes: number, atUs: number): void {
    this.objects++;
    if (this.firstUs === null) { this.firstUs = atUs; this.lastUs = atUs; this.firstBytes = bytes; return; }
    this.lastUs = Math.max(this.lastUs, atUs);
    this.bytes += bytes;
  }

  /** Live media bytes; ignored before the first probe object. */
  observeLive(bytes: number, atUs: number): void {
    if (this.firstUs === null || atUs < this.firstUs) return;
    this.bytes += bytes;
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
   * live media behind it.
   */
  readonly earlyUpshiftUs: number;
  readonly decideByUs: number;
  /**
   * A burst that ended on its own with too little data to time (a lower bound
   * below the target, or too few bytes) says nothing about the link, only
   * that the request was small. Probe again after this long, with a larger
   * request, instead of backing off.
   */
  readonly smallRetryUs: number;
  /** Consecutive small bursts retried before backing off as usual. */
  readonly maxSmallRetries: number;
}

export const DEFAULT_UPSHIFT_PROBE_OPTIONS: UpshiftProbeOptions = {
  headroom: 1.3,
  initialBackoffUs: 10_000_000,
  maxBackoffUs: 120_000_000,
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
  smallRetryUs: 3_000_000,
  maxSmallRetries: 2,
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
export type ProbeVerdict =
  | { readonly upshift: true; readonly estimateKbps: number; readonly result: ProbeResult }
  | { readonly upshift: false; readonly estimateKbps: number | null; readonly result: ProbeResult;
    /** The burst was too small to judge; the next probe follows soon and should ask for more. */
    readonly retryLarger: boolean;
    /** A full measurement below the rate already being played: the next probe waits the longest backoff. */
    readonly belowCurrent?: boolean;
    /** How long until the next probe may start. */
    readonly nextProbeInUs: number };

/**
 * Probing schedule: at most one probe in flight, exponential backoff after a
 * probe that fails or shows too little capacity, reset after an upshift or
 * a downshift.
 */
export class UpshiftProbe {
  private inFlight: { id: number; meter: ProbeMeter; startedUs: number; handle: ProbeHandle | null;
    requiredKbps: number; currentKbps: number | undefined; firstByteUs: number;
    onVerdict: (v: ProbeVerdict) => void } | null = null;
  private nextProbeUs = 0;
  private backoffUs: number;
  private seq = 0;
  private smallStreak = 0;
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
  resetBackoff(): void { this.backoffUs = this.options.initialBackoffUs; this.smallStreak = 0; }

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
      requiredKbps: params.requiredKbps, currentKbps: params.currentKbps, firstByteUs, onVerdict: params.onVerdict };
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
          this.finish(ok ? state.meter.result(this.options.minBytes, this.options.minDurationUs)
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

  private decideEarly(): void {
    const state = this.inFlight;
    if (!state) return;
    const now = this.clock.now(), elapsed = state.meter.elapsedUs(now);
    if (elapsed === null || elapsed < this.options.earlyUpshiftUs) return;
    const result = state.meter.result(this.options.minBytes, this.options.minDurationUs, true, now);
    const enough = result.kind === 'measured' && result.linkKbps >= state.requiredKbps * this.options.headroom;
    if (!enough && elapsed < this.options.decideByUs) return;
    // Settle first: cancelling can report the stream's local discard
    // synchronously, which must not overwrite this verdict.
    this.finish(result);
    state.handle?.cancel();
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

  /** @param supplyLimited The burst ended because the request ran out, not because of a deadline. */
  private finish(result: ProbeResult, supplyLimited = false): void {
    const state = this.inFlight;
    if (!state) return;
    this.inFlight = null;
    const now = this.clock.now();
    const enough = result.kind === 'measured' && result.linkKbps >= state.requiredKbps * this.options.headroom;
    const small = supplyLimited && !enough
      && (result.kind === 'inconclusive' || (result.kind === 'measured' && result.lowerBound));
    const retryLarger = small && this.smallStreak < this.options.maxSmallRetries;
    // A full measurement (not a lower bound) below what is already being
    // played says the link is at its limit: probing again soon would only
    // take from the live media. A downshift starts the schedule over.
    const belowCurrent = !enough && !retryLarger && result.kind === 'measured' && !result.lowerBound
      && state.currentKbps !== undefined && state.currentKbps > 0 && result.linkKbps < state.currentKbps;
    if (enough) {
      this.backoffUs = this.options.initialBackoffUs;
      this.smallStreak = 0;
    } else if (retryLarger) {
      // Not evidence about the link: neither back off nor double the backoff.
      this.smallStreak++;
      this.nextProbeUs = now + this.options.smallRetryUs;
    } else if (belowCurrent) {
      this.smallStreak = 0;
      this.backoffUs = this.options.maxBackoffUs;
      this.nextProbeUs = now + this.backoffUs;
    } else {
      this.smallStreak = 0;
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
    this.history.push({ ...verdict, atUs: now });
    if (this.history.length > 32) this.history.shift();
    state.onVerdict(verdict);
  }
}
