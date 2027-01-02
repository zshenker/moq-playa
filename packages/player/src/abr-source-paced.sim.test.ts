/**
 * Source-paced ABR simulation.
 *
 * A live publisher cannot send media faster than it is captured: each frame
 * leaves the relay when it exists, so a receiver with spare capacity sees the
 * link sit idle between frames. Any estimator that divides bytes by
 * wall-clock arrival spacing therefore measures the ENCODING rate, not the
 * capacity — the problem low-latency DASH met with chunked CMAF.
 *
 * These scenarios drive the real `MoqtPlayer` ABR loop with that delivery
 * shape. A mock relay serves each subscription from its start group,
 * frame-by-frame at capture pace, through a single work-conserving
 * bottleneck of fixed capacity; past frames (an AbsoluteStart behind the
 * live edge) leave at link rate, as from a relay cache.
 *
 * Boundary: transport, decoder, renderer and MSE are fakes; CMAF assembly is real on one simulated
 * clock. Every rendered-frame callback is synthesized on arrival, and the MSE
 * buffer depth is scripted — the suite tests the ABR DECISION, not playout.
 *
 * @module
 */

import type { PlaybackEvent, RecoveryController } from '@openmoq/playback';
import { DEFAULT_ABR_DOWNSHIFT_FIT } from './config.js';
import { describe, it, expect, vi, beforeAll, afterAll } from 'vitest';
import { CmafAssembler } from '../../browser/src/cmaf-assembler.js';
import { MoqtPlayer } from './player.js';
import type { PlayerError } from './errors.js';
import type { MoqtPlayerConfig } from './config.js';
import type { MoqtConnection } from '@openmoq/webtransport';
import type { ControlMessage, MoqtObject } from '@openmoq/transport';
import { varint, ObjectStatus } from '@openmoq/transport';
import { encodeLocHeaders, locWireProfileForDraft } from '@openmoq/loc';
import { NON_SYNC_FLAGS, SYNC_FLAGS, buildChunk, videoInit } from '../../locmaf/test-support/cmaf.js';
import { DEFAULT_UPSHIFT_PROBE_OPTIONS } from './upshift-probe.js';

// ─── Media and link model ────────────────────────────────────────────

const FPS = 30;
const FRAME_US = 33_333;
const GOP_FRAMES = 60; // ≈2s groups — the player's default GOP assumption
const KEYFRAME_SHARE = 0.2;
const TICK_US = 16_667;
const PATH_DELAY_US = 20_000;
/** Publisher wall clock at simulation time 0: LOC capture timestamps are epoch µs. */
const PUBLISHER_EPOCH_US = 1_762_000_000_000_000;
/** CMAF media timeline: `videoInit()` declares 90 kHz; the origin is arbitrary. */
const CMAF_TIMESCALE = 90_000;
const CMAF_ORIGIN_TICKS = 123_456_789n;
const CMAF_FRAME_TICKS = CMAF_TIMESCALE / FPS;

interface Rung { readonly name: string; readonly bitrateBps: number }

let LADDER: readonly Rung[] = [
  { name: 'v6000', bitrateBps: 6_000_000 },
  { name: 'v3000', bitrateBps: 3_000_000 },
  { name: 'v1500', bitrateBps: 1_500_000 },
  { name: 'v800', bitrateBps: 800_000 },
  { name: 'v400', bitrateBps: 400_000 },
];

function frameBytes(bitrateBps: number, frameIndex: number, groupFrames = GOP_FRAMES, keyframeShare = KEYFRAME_SHARE): number {
  const gopBytes = bitrateBps * (groupFrames / FPS) / 8;
  return Math.round(frameIndex % groupFrames === 0
    ? gopBytes * keyframeShare
    : gopBytes * (1 - keyframeShare) / (groupFrames - 1));
}

/** LOC audio, one frame per Group as Opus and AAC publishers send it. */
const AUDIO = 'audio', AUDIO_BPS = 96_000;

function catalogJson(packaging: 'loc' | 'cmaf', cmafHeader: 'real' | 'opaque' = 'real', audio = false): string {
  return JSON.stringify({
    version: 1,
    tracks: LADDER.map((r, i) => ({
      name: r.name, packaging, isLive: true, role: 'video', renderGroup: 1, altGroup: 1,
      codec: 'avc1.64001f', width: 320 * (5 - i), height: 180 * (5 - i), bitrate: r.bitrateBps,
      ...(packaging === 'cmaf'
        ? { initData: cmafHeader === 'real' ? Buffer.from(videoInit()).toString('base64') : 'AAAA' }
        : {}),
    }) as object).concat(audio ? [{ name: AUDIO, packaging: 'loc', isLive: true, role: 'audio', renderGroup: 1,
      codec: 'opus', samplerate: 48_000, channelConfig: '2', bitrate: AUDIO_BPS }] : []),
  });
}

interface Subscription {
  readonly requestId: bigint;
  readonly alias: bigint;
  readonly trackName: string;
  /** First group served; resolved from the filter against the live edge. */
  readonly startGroup: bigint;
  /** Next frame index to release. */
  nextFrame: number;
  acked: boolean;
  readonly ackAtUs: number;
  /** Largest Object when the subscription was made: its Joining Location. */
  readonly joiningFrame: number;
  active: boolean;
  /** Forward state 0: the relay holds this subscription's objects back. */
  paused: boolean;
  /** Subscriber priority: a lower value is sent first. */
  priority: number;
}

type Queued = Omit<InFlight, 'arrivalUs'>;

interface InFlight {
  readonly sub: Subscription;
  readonly frameIndex: number;
  readonly bytes: number;
  /** When the frame may leave the relay. */
  readonly releaseUs: number;
  readonly arrivalUs: number;
  /** Set for a frame served by a FETCH rather than the subscription. */
  readonly fetch?: JoiningFetch;
}

/** An Absolute Joining FETCH being served from the relay's cache. */
interface JoiningFetch {
  readonly requestId: bigint;
  readonly streamId: bigint;
  readonly sub: Subscription;
  /** Next frame index to release, and the last one (the Joining Location). */
  nextFrame: number;
  readonly lastFrame: number;
  readonly releaseAtUs: number;
  /** When the next frame may leave, as far as the relay's own pace goes. */
  pacedAtUs: number;
  paced?: boolean;
  readonly priority: number;
  started: boolean;
  /** Draft 22: a fill on the SUBSCRIBE rather than a FETCH of its own. */
  readonly fill?: boolean;
  /** A standalone FETCH whose Objects go to its own receiver. */
  readonly receiver?: { onObject(o: MoqtObject, c: unknown): void; onClosed?(t: string, c: unknown): void };
}

/**
 * Mock relay + bottleneck link. Serves every active subscription from its
 * start group at capture pace, serialised through one server that sends by
 * subscriber priority, then release order.
 */
class SourcePacedRelay {
  nowUs = 0;
  private nextRequestId = 0n;
  private allocateRequestId(): bigint { const id = this.nextRequestId; this.nextRequestId += 2n; return id; }
  private serverFreeUs = 0;
  readonly subs = new Map<bigint, Subscription>();
  /** Frames released by the relay and waiting for the bottleneck link. */
  private readonly queued: Queued[] = [];
  private readonly inFlight: InFlight[] = [];
  readonly adapter: Pick<MoqtConnection, 'onMessage' | 'onObject' | 'onDataStream' | 'onStreamClosed' | 'onClose'>;
  /** Bytes the link carried — the ground truth an estimator should approach. */
  carriedBits = 0;
  /** Every SUBSCRIBE the player sent, in order. */
  readonly unsubscribes: { atUs: number; requestId: bigint }[] = [];
  readonly subscribes: { atUs: number; requestId: bigint; trackName: string; options: any }[] = [];
  /** Every REQUEST_UPDATE the player sent, in order. */
  readonly updates: { atUs: number; requestId: bigint; options: any }[] = [];
  /** Once set, the session is gone: requests fail as on a closed session. */
  closed = false;
  /** Requests attempted after the session closed. */
  rejectedAfterClose = 0;
  /** Every Joining FETCH the player sent, in order. */
  readonly joiningFetches: { atUs: number; requestId: bigint; options: any }[] = [];
  /** Draft 22: every fill served on a SUBSCRIBE. */
  readonly fills: { atUs: number; requestId: bigint; startGroup: bigint }[] = [];
  /** Every standalone FETCH the player sent, in order. */
  readonly standaloneFetches: { atUs: number; requestId: bigint; trackName: string; options: any }[] = [];
  /** How the relay answers a standalone FETCH. */
  /** 'current-group-only': like a relay that keeps one group, an older group is refused. */
  standaloneFetchMode: 'serve' | 'refuse' | 'current-group-only' | 'silent' = 'serve';
  /** The minimum round-trip time the connection statistics report, in ms; none when unset. */
  connectionMinRttMs: number | undefined = undefined;
  congestedUntilUs = Infinity;
  /**
   * How far ahead of the bottleneck the relay commits frames, in µs of link
   * time: the sender's window queued in the network (a shaper's buffer, say).
   * Priority applies only as a frame enters that queue, so a committed probe
   * burst delays the live frames behind it. 0 sends each frame as the link frees.
   */
  sendAheadUs = 0;
  /** From this time the link carries this rate instead, until `endUs` if set. */
  capacityDrop: { readonly atUs: number; readonly bps: number; readonly endUs?: number } | null = null;
  /** Nothing leaves in this interval; what was held leaves at link rate after it. */
  outage: { readonly atUs: number; readonly endUs: number } | null = null;
  /** Video sent in this interval waits for its end, as behind a lost packet, while audio passes. */
  videoHold: { readonly atUs: number; readonly endUs: number } | null = null;
  /** A REQUEST_UPDATE for the next Group ends the Group being sent, as relays do. */
  updateEndsGroup = false;
  /** The past a switch asks for comes at this rate (b/s) beside the live video, rather than ahead of it. */
  refillBps = Infinity;
  /** Its first picture comes at that rate too; otherwise it comes at link rate. */
  refillKeyframePaced = false;
  /** The Group a subscription joins part way never says that it ended, as when its stream is reset. */
  joinedGroupUnended = false;
  /** Nor does this video Group. */
  unendedGroup: number | null = null;
  private readonly fetches: JoiningFetch[] = [];
  private readonly cancelledFetches = new Set<bigint>();

  constructor(
    private readonly capacityBps: number,
    private readonly catalog: string,
    private readonly packaging: 'loc' | 'cmaf',
    /** Actual bytes as a fraction of the catalog bitrate (VBR undershoot). */
    private readonly contentScale = 1,
    /** Whether LOC frames carry a capture timestamp. */
    private readonly captureTimestamps = true,
    /** Whether the relay schedules by subscriber priority, or sends in release order. */
    private readonly honoursPriority = true,
    /** How the relay answers a Joining FETCH: serve it, refuse it, or accept it and never send. */
    private readonly joiningFetchMode: 'serve' | 'refuse' | 'stall' = 'serve',
    /** Draft 22: the past comes as a fill on the SUBSCRIBE (§3.4), and there is no Joining FETCH. */
    private readonly draft: 14 | 16 | 18 | 22 = 16,
    private readonly groupFrames = GOP_FRAMES,
    private readonly keyframeShare = KEYFRAME_SHARE,
  ) {
    const relay = this;
    // The mock implements only the player-facing surface; expose typed delivery callbacks here.
    this.adapter = {
      draftVersion: draft,
      session: { state: 'established', subscribe: vi.fn(() => ({ requestId: varint(1), actions: [] })), close: vi.fn(() => []) },
      onMessage: null, onClose: null, onError: null, onDataStream: null, onObject: null,
      onStreamClosed: null, onDatagram: null, onNamespaceMessage: null, onQlogEvent: null,
      connect: vi.fn(async () => {}),
      subscribe: vi.fn(async (_ns: Uint8Array[], name: Uint8Array, opts?: any) => {
        if (relay.closed) { relay.rejectedAfterClose++; throw new Error('Cannot subscribe in state closed; session must be ESTABLISHED'); }
        const requestId = relay.allocateRequestId();
        relay.subscribes.push({ atUs: relay.nowUs, requestId, trackName: new TextDecoder().decode(name), options: opts });
        opts?.onRequestId?.(requestId);
        if (relay.refuseSubscribes) {
          queueMicrotask(() => relay.adapter.onMessage?.({ type: 'REQUEST_ERROR', requestId: varint(requestId), errorCode: varint(0),
            retryInterval: varint(1_001), errorReason: 'origin unreachable' } as unknown as ControlMessage));
          return varint(requestId);
        }
        relay.addSubscription(requestId, new TextDecoder().decode(name), opts?.subscriptionFilter, opts?.subscriberPriority);
        const fillStart = opts?.fill?.filter?.type === 'AbsoluteStart' ? Number(opts.fill.filter.startGroup) * this.groupFrames : undefined;
        const sub = relay.subs.get(requestId)!;
        if ((relay.draft === 22) && fillStart !== undefined && fillStart <= sub.joiningFrame) {
          // The fill stream bears the SUBSCRIBE's Request ID.
          relay.fills.push({ atUs: relay.nowUs, requestId, startGroup: BigInt(opts.fill.filter.startGroup) });
          if (relay.joiningFetchMode === 'serve') relay.fetches.push({
            requestId, streamId: requestId * 1_000_000n + 999_999n, sub, nextFrame: fillStart, lastFrame: sub.joiningFrame,
            releaseAtUs: relay.nowUs + 2 * PATH_DELAY_US, pacedAtUs: relay.nowUs + 2 * PATH_DELAY_US, priority: Number(opts.fill.subscriberPriority ?? sub.priority), started: false, fill: true,
          });
        }
        return varint(requestId);
      }),
      requestUpdate: vi.fn(async (id: bigint, opts?: any) => {
        if (relay.closed) { relay.rejectedAfterClose++; throw new Error('Cannot update in state closed; session must be ESTABLISHED'); }
        relay.updates.push({ atUs: relay.nowUs, requestId: BigInt(id), options: opts });
        const sub = relay.subs.get(BigInt(id));
        if (sub !== undefined && opts?.subscriberPriority !== undefined) sub.priority = Number(opts.subscriberPriority);
        if (sub !== undefined && opts?.forward !== undefined) {
          const forward = Number(opts.forward);
          // Resuming a live track starts at the next group; what was held back is skipped.
          if (sub.paused && forward === 1) sub.nextFrame = Math.max(sub.nextFrame, Number(relay.liveGroup() + 1n) * this.groupFrames);
          sub.paused = forward === 0;
        }
        if (relay.updateEndsGroup && sub !== undefined && sub.trackName !== AUDIO && opts?.subscriptionFilter?.type === 'NextGroupStart') {
          const from = Number(relay.liveGroup() + 1n) * this.groupFrames;
          sub.nextFrame = Math.max(sub.nextFrame, from);
          for (let i = relay.queued.length - 1; i >= 0; i--) if (relay.queued[i]!.sub === sub && relay.queued[i]!.frameIndex < from) relay.queued.splice(i, 1);
        }
        return varint(relay.allocateRequestId());
      }),
      unsubscribe: vi.fn(async (id: bigint) => {
        relay.unsubscribes.push({ atUs: relay.nowUs, requestId: BigInt(id) });
        const sub = relay.subs.get(BigInt(id));
        if (sub) sub.active = false;
      }),
      getConnectionStats: async () => relay.connectionMinRttMs === undefined ? undefined : { minRtt: relay.connectionMinRttMs },
      // Standalone FETCH: a cached range of any track, served like a Joining
      // FETCH (all frames released at once, at the request's priority).
      fetch: vi.fn(async (_ns: Uint8Array[], name: Uint8Array, opts?: any) => {
        if (relay.closed) { relay.rejectedAfterClose++; throw new Error('Cannot fetch in state closed; session must be ESTABLISHED'); }
        const requestId = relay.allocateRequestId();
        opts?.onRequestId?.(requestId);
        const trackName = new TextDecoder().decode(name);
        relay.standaloneFetches.push({ atUs: relay.nowUs, requestId, trackName, options: opts });
        if (!opts?.receiver) return varint(requestId);
        if (relay.standaloneFetchMode === 'refuse') throw new Error('REQUEST_ERROR NOT_SUPPORTED');
        if (relay.standaloneFetchMode === 'silent') return varint(requestId);
        const largest = Math.floor(relay.nowUs / FRAME_US);
        if (relay.standaloneFetchMode === 'current-group-only' && Number(opts.startGroup) < Math.floor(largest / this.groupFrames)) {
          throw new Error('REQUEST_ERROR 0x11 history unavailable');
        }
        const first = Number(opts.startGroup) * this.groupFrames + Number(opts.startObject ?? 0n);
        const endGroup = Number(opts.endGroup ?? 0n), endObject = Number(opts.endObject ?? 0n);
        const last = Math.min(largest, endObject === 0 ? (endGroup + 1) * this.groupFrames - 1 : endGroup * this.groupFrames + endObject - 1);
        if (first > last) throw new Error('REQUEST_ERROR INVALID_RANGE');
        const sub: Subscription = {
          requestId, alias: 0n, trackName, startGroup: BigInt(opts.startGroup), nextFrame: first, acked: true, ackAtUs: relay.nowUs,
          joiningFrame: last, active: true, paused: false, priority: Number(opts.subscriberPriority ?? 128),
        };
        relay.fetches.push({
          requestId, streamId: requestId * 1_000_000n + 999_999n, sub, nextFrame: first, lastFrame: last,
          releaseAtUs: relay.nowUs + 2 * PATH_DELAY_US, pacedAtUs: relay.nowUs + 2 * PATH_DELAY_US, priority: Number(opts.subscriberPriority ?? 128), started: false,
          receiver: opts.receiver,
        });
        return varint(requestId);
      }),
      // Absolute Joining FETCH (draft-18 §10.12.2): the subscription's groups
      // from Joining Start up to its Joining Location, served from cache.
      joiningFetch: vi.fn(async (opts: any) => {
        if (relay.closed) { relay.rejectedAfterClose++; throw new Error('Cannot fetch in state closed; session must be ESTABLISHED'); }
        const requestId = relay.allocateRequestId();
        opts?.onRequestId?.(requestId);
        relay.joiningFetches.push({ atUs: relay.nowUs, requestId, options: opts });
        const sub = relay.subs.get(BigInt(opts.joiningRequestId));
        const first = Number(opts.joiningStart) * this.groupFrames;
        if ((relay.draft === 22)) throw new Error('draft-22 has no Joining FETCH');
        if (relay.joiningFetchMode === 'refuse') throw new Error('REQUEST_ERROR NOT_SUPPORTED');
        if (relay.joiningFetchMode === 'stall') return varint(requestId);
        if (!sub || opts.joiningFetchType !== 'absolute' || first > sub.joiningFrame) {
          throw new Error('REQUEST_ERROR INVALID_RANGE: joining start past the Joining Location');
        }
        relay.fetches.push({
          requestId, streamId: requestId * 1_000_000n + 999_999n, sub, nextFrame: first, lastFrame: sub.joiningFrame,
          releaseAtUs: relay.nowUs + 2 * PATH_DELAY_US, pacedAtUs: relay.nowUs + 2 * PATH_DELAY_US, priority: Number(opts.subscriberPriority ?? 128), started: false,
        });
        return varint(requestId);
      }),
      fetchCancel: vi.fn(async (id: bigint) => { relay.cancelledFetches.add(BigInt(id)); }),
      cancelFill: vi.fn(async (id: bigint) => { relay.cancelledFetches.add(BigInt(id)); }),
      trackStatus: vi.fn(async (_ns: unknown, _n: unknown, opts?: { onRequestId?: (id: bigint) => void }) => {
        const id = relay.allocateRequestId();
        opts?.onRequestId?.(id);
        return varint(id);
      }),
      subscribeNamespace: vi.fn(async () => varint(relay.allocateRequestId())),
      cancelNamespace: vi.fn(async () => {}),
      close: vi.fn(async () => {}),
    } as unknown as SourcePacedRelay['adapter'];
  }

  private videoBytes(trackName: string, frameIndex: number): number {
    const { bitrateBps } = LADDER.find(r => r.name === trackName)!;
    return Math.round(frameBytes(bitrateBps, frameIndex, this.groupFrames, this.keyframeShare) * this.contentScale);
  }

  liveGroup(): bigint {
    return BigInt(Math.floor(this.nowUs / FRAME_US / this.groupFrames));
  }

  private addSubscription(requestId: bigint, trackName: string, filter: any, subscriberPriority?: unknown): void {
    // The catalog subscription is answered with the catalog object, not media.
    // A SUBSCRIBE only delivers newly published objects (draft-18 §10.7): its
    // filter may name a start in the past, but nothing before the Largest
    // Object is sent. The past comes by FETCH.
    const largestFrame = Math.floor(this.nowUs / FRAME_US);
    const nextGroupStart = Number(this.liveGroup() + 1n) * this.groupFrames;
    const nextFrame = trackName === AUDIO || filter?.type === 'LargestObject' ? largestFrame + 1
      : filter?.type === 'AbsoluteStart' ? Math.max(Number(filter.startGroup) * this.groupFrames, largestFrame + 1)
        : nextGroupStart;
    this.subs.set(requestId, {
      requestId, alias: requestId + 1000n, trackName, startGroup: BigInt(Math.floor(nextFrame / this.groupFrames)),
      nextFrame, joiningFrame: largestFrame, priority: Number(subscriberPriority ?? 128),
      acked: false, ackAtUs: this.nowUs + 2 * PATH_DELAY_US, active: true, paused: false,
    });
  }

  /**
   * Put queued frames on the bottleneck link until it is busy past `untilUs`.
   * Each time the link frees, the relay sends the waiting frame with the best
   * subscriber priority, oldest first within a priority. A paused (forward 0)
   * or ended subscription's frames that have not started are never sent.
   */
  private transmit(untilUs: number): void {
    const stopped = (q: Queued) => q.fetch ? this.cancelledFetches.has(q.fetch.requestId) : !q.sub.active || q.sub.paused;
    const priority = (q: Queued) => (this.honoursPriority ? q.fetch?.priority ?? q.sub.priority : 0);
    /** When a frame could start: once the link frees, it exists, and nothing holds it. */
    const ready = (q: Queued) => {
      const at = Math.max(this.serverFreeUs - this.sendAheadUs, q.releaseUs), hold = this.videoHold;
      return hold && q.sub.trackName !== AUDIO && at >= hold.atUs && at < hold.endUs ? hold.endUs : at;
    };
    for (;;) {
      for (let i = this.queued.length - 1; i >= 0; i--) if (stopped(this.queued[i]!)) this.queued.splice(i, 1);
      if (this.queued.length === 0) return;
      const t = Math.min(...this.queued.map(ready));
      if (t > untilUs) return;
      let best = -1;
      for (let i = 0; i < this.queued.length; i++) {
        const q = this.queued[i]!;
        if (ready(q) > t) continue;
        const b = best < 0 ? undefined : this.queued[best]!;
        if (b === undefined || priority(q) < priority(b) || (priority(q) === priority(b) && q.releaseUs < b.releaseUs)) best = i;
      }
      const [q] = this.queued.splice(best, 1);
      const free = Math.max(this.serverFreeUs, t, q!.releaseUs);
      const start = this.outage && free >= this.outage.atUs && free < this.outage.endUs ? this.outage.endUs : free;
      const bps = this.capacityDrop && start >= this.capacityDrop.atUs && start < (this.capacityDrop.endUs ?? Infinity) ? this.capacityDrop.bps
        : start < this.congestedUntilUs ? this.capacityBps : 30_000_000;
      this.serverFreeUs = start + (q!.bytes * 8 * 1_000_000) / bps;
      this.inFlight.push({ ...q!, arrivalUs: Math.round(this.serverFreeUs + PATH_DELAY_US) });
    }
  }

  /** Answer subscriptions, release due frames into the link, deliver arrivals. */
  advanceTo(targetUs: number, setClock: (us: number) => void): void {
    if (this.closed) { setClock(targetUs); return; }
    for (const sub of this.subs.values()) {
      if (sub.acked || sub.ackAtUs > targetUs) continue;
      sub.acked = true;
      this.adapter.onMessage?.({
        type: 'SUBSCRIBE_OK', requestId: varint(sub.requestId), trackAlias: varint(sub.alias),
        // LARGEST_OBJECT (0x09): the track has content once the source starts.
        parameters: new Map(sub.joiningFrame >= 0 ? [[0x09n, [{
          group: BigInt(Math.floor(sub.joiningFrame / this.groupFrames)), object: BigInt(sub.joiningFrame % this.groupFrames),
        }]]] : []),
        trackExtensions: new Map(),
      } as unknown as ControlMessage);
      if (sub.trackName === 'catalog') {
        const catalogObject: MoqtObject = {
          kind: 'data', trackAlias: sub.alias, groupId: 0n, subgroupId: 0n, objectId: 0n,
          publisherPriority: undefined, payload: new TextEncoder().encode(this.catalog),
        };
        this.adapter.onObject?.(0n, catalogObject);
        sub.active = false;
      }
    }

    // Release every frame that exists by targetUs, in capture order across
    // subscriptions, through one FIFO bottleneck.
    const due: Array<{ sub: Subscription; frameIndex: number; releaseUs: number }> = [];
    for (const sub of this.subs.values()) {
      if (!sub.active || !sub.acked || sub.paused) continue;
      while (sub.nextFrame * FRAME_US <= targetUs) {
        // Already-captured frames (cache) leave as soon as the subscription is live.
        due.push({ sub, frameIndex: sub.nextFrame, releaseUs: Math.max(sub.nextFrame * FRAME_US, sub.ackAtUs) });
        sub.nextFrame++;
      }
    }
    // A Joining FETCH's frames are already cached: all are released at once,
    // in order, on one stream through the same bottleneck.
    const fetched: Array<{ sub: Subscription; frameIndex: number; releaseUs: number; fetch: JoiningFetch }> = [];
    for (const fetch of this.fetches) {
      if (fetch.releaseAtUs > targetUs || this.cancelledFetches.has(fetch.requestId)) continue;
      while (fetch.nextFrame <= fetch.lastFrame) {
        const readyUs = fetch.pacedAtUs + (fetch.receiver || (!fetch.paced && !this.refillKeyframePaced) ? 0 : this.videoBytes(fetch.sub.trackName, fetch.nextFrame) * 8e6 / this.refillBps);
        if (readyUs > targetUs) break;
        fetched.push({ sub: fetch.sub, frameIndex: fetch.nextFrame, releaseUs: readyUs, fetch });
        fetch.pacedAtUs = readyUs;
        fetch.paced = true;
        fetch.nextFrame++;
      }
    }
    const released: Array<{ sub: Subscription; frameIndex: number; releaseUs: number; fetch?: JoiningFetch }> = [...due, ...fetched];
    for (const d of released.sort((a, b) => a.releaseUs - b.releaseUs)) {
      const bytes = d.sub.trackName === AUDIO ? AUDIO_BPS / 8 / FPS : this.videoBytes(d.sub.trackName, d.frameIndex);
      this.queued.push({ sub: d.sub, frameIndex: d.frameIndex, bytes, releaseUs: d.releaseUs,
        ...(d.fetch !== undefined ? { fetch: d.fetch } : {}) });
    }
    this.transmit(targetUs);
    this.inFlight.sort((a, b) => a.arrivalUs - b.arrivalUs);

    while (this.inFlight.length > 0 && this.inFlight[0]!.arrivalUs <= targetUs) {
      const f = this.inFlight.shift()!;
      // An unsubscribed track's streams are reset; nothing more arrives.
      // Its frames still waiting for the link were dropped by transmit().
      // A FETCH outlives its subscription (it has its own request).
      if (f.fetch ? this.cancelledFetches.has(f.fetch.requestId) : !f.sub.active) continue;
      setClock(Math.max(f.arrivalUs, this.nowUs));
      this.carriedBits += f.bytes * 8;
      const audio = f.sub.trackName === AUDIO, groupFrames = audio ? 1 : this.groupFrames;
      const groupId = BigInt(Math.floor(f.frameIndex / groupFrames));
      const objectId = f.frameIndex % groupFrames;
      const streamId = f.fetch ? f.fetch.streamId : f.sub.requestId * 1_000_000n + groupId;
      if (f.fetch?.receiver) {
        const context = { requestId: f.fetch.requestId, streamId: f.fetch.streamId, signal: new AbortController().signal };
        f.fetch.started = true;
        f.fetch.receiver.onObject({
          kind: 'data', trackAlias: 0n, groupId, subgroupId: 0n, objectId: BigInt(objectId),
          publisherPriority: undefined, payload: new Uint8Array(f.bytes),
        } as MoqtObject, context);
        if (f.frameIndex === f.fetch.lastFrame) f.fetch.receiver.onClosed?.('fin', context);
        continue;
      }
      if (f.fetch && !f.fetch.started) {
        f.fetch.started = true;
        this.adapter.onDataStream?.(streamId, {
          type: 'fetch', header: { requestId: f.fetch.requestId }, ...(f.fetch.fill ? { fill: true } : {}),
        });
      }
      // Objects on a FETCH stream carry no alias (§10.4.4); the player maps them.
      const wireAlias = f.fetch ? 0n : f.sub.alias;
      // CMAF: one low-latency chunk per frame, with a real moof (tfdt,
      // duration, sync flag) around the frame's bytes.
      const payload = this.packaging === 'cmaf'
        ? buildChunk({
          bmdt: CMAF_ORIGIN_TICKS + BigInt(f.frameIndex * CMAF_FRAME_TICKS),
          samples: [{ duration: CMAF_FRAME_TICKS, size: f.bytes, flags: objectId === 0 ? SYNC_FLAGS : NON_SYNC_FLAGS }],
          mdat: new Uint8Array(f.bytes),
        })
        : new Uint8Array(f.bytes);
      if (this.packaging === 'loc' && !audio) payload.set([0, 0, 0, 1, objectId === 0 ? 0x65 : 0x41]);
      const frame: MoqtObject = {
        kind: 'data', trackAlias: wireAlias, groupId, subgroupId: 0n, objectId: BigInt(objectId),
        publisherPriority: undefined, payload,
        extensions: this.packaging === 'loc'
          ? encodeLocHeaders({ ...(this.captureTimestamps ? { captureTimestamp: BigInt(PUBLISHER_EPOCH_US + f.frameIndex * FRAME_US) } : {}),
            ...(audio ? {} : { videoFrameMarking: { startOfFrame: true, endOfFrame: true, independent: objectId === 0,
              discardable: false, baseLayerSync: false, temporalId: 0 } }) }, { wireProfile: locWireProfileForDraft(this.draft) })
          : new Uint8Array(0),
      };
      this.adapter.onObject?.(streamId, frame);
      const unended = !audio && (Number(groupId) === this.unendedGroup
        || this.joinedGroupUnended && groupId === BigInt(Math.floor(f.sub.joiningFrame / groupFrames)));
      if (this.packaging === 'loc' && objectId === groupFrames - 1 && !unended) {
        const groupEnd: MoqtObject = {
          kind: 'gap', trackAlias: wireAlias, groupId, subgroupId: 0n,
          objectId: BigInt(groupFrames), status: ObjectStatus.END_OF_GROUP,
        };
        this.adapter.onObject?.(streamId, groupEnd);
      }
      if (f.fetch && f.frameIndex === f.fetch.lastFrame) this.adapter.onStreamClosed?.(streamId, undefined, 'fin');
      // The playout model judges live delivery against capture time. Fetched
      // frames are past media filling a gap, so they stay out of its accounting.
      if (!f.fetch && !audio) this.onFrameDelivered?.(f.sub.trackName, f.frameIndex * FRAME_US);
    }
    setClock(targetUs);
  }

  onFrameDelivered: ((trackName: string, captureUs: number) => void) | undefined;

  /** The source is gone: end every media subscription, refuse new ones. */
  sourceGone(): void {
    this.refuseSubscribes = true;
    for (const sub of this.subs.values()) {
      if (!sub.active || sub.trackName === 'catalog') continue;
      sub.active = false;
      this.adapter.onMessage?.({ type: 'PUBLISH_DONE', requestId: varint(sub.requestId), statusCode: varint(0),
        streamCount: varint(0), errorReason: 'track ended' } as unknown as ControlMessage);
    }
  }
  refuseSubscribes = false;

  /** The relay drops the session: in-flight media is lost, and requests fail from now on. */
  close(): void {
    this.closed = true;
    for (const sub of this.subs.values()) sub.active = false;
    this.adapter.onClose?.(0, 'relay closed the session');
  }
}

// ─── Player harness ──────────────────────────────────────────────────

/** Initial playout delay behind capture, and the refill wait after a stall. */
const PLAYOUT_DELAY_US = 500_000;
const REBUFFER_US = 500_000;
/** Frames held before playback rejoins after a LOC stall: a 200 ms cushion. */
const REJOIN_FRAMES = 6;

interface Scenario {
  readonly suppressStallCallbacks?: boolean;
  readonly groupFrames?: number;
  readonly keyframeShare?: number;
  readonly allowLiveRestart?: boolean;
  /** Application actions triggered by a committed quality switch. */
  readonly onSwitch?: (player: MoqtPlayer, nowUs: number, reason: string) => void;
  readonly congestedUntilUs?: number;
  readonly outage?: { readonly atUs: number; readonly endUs: number };
  /** Public manual selections on an ample link to exercise ladder boundaries. */
  readonly selections?: readonly { atUs: number; track: string }[];
  readonly packaging: 'loc' | 'cmaf';
  readonly capacityBps: number;
  readonly durationUs: number;
  /**
   * CMAF only: scripted MSE buffer-ahead (µs) once media has arrived; null =
   * no signal. Before the first video chunk the buffer is always null — MSE
   * cannot hold media that has not been delivered.
   */
  readonly bufferAheadUs?: (nowUs: number) => number | null;
  /**
   * Replace the player's estimator with one that reports the true link
   * capacity. The CONTROL: it shows what the decision logic does when the
   * bandwidth signal is right, so a defect can be pinned on the estimator.
   */
  readonly oracleEstimate?: boolean;
  /** Actual bytes as a fraction of the catalog bitrate. Default 1. */
  readonly contentScale?: number;
  /** LOC: whether frames carry a capture timestamp. Default true. */
  readonly captureTimestamps?: boolean;
  /** Start rung index (0 = top). Default: the player's `auto` (mid-ladder). */
  readonly startLevel?: number;
  /** Extra player configuration. */
  readonly playerConfig?: Partial<MoqtPlayerConfig>;
  /** Draft the relay speaks (default 16). */
  readonly draft?: 14 | 16 | 18 | 22;
  /** How the relay answers a Joining FETCH (default 'serve'). */
  readonly joiningFetch?: 'serve' | 'refuse' | 'stall';
  /** Whether the relay honours subscriber priority (default true). */
  readonly relayPriority?: boolean;
  /** The relay drops the session at this time (µs). */
  readonly closeAtUs?: number;
  /** How the relay answers a standalone FETCH (default 'serve'). */
  readonly standaloneFetch?: 'serve' | 'refuse' | 'current-group-only' | 'silent';
  /** The minimum round-trip time the connection statistics report, in ms. */
  readonly connectionMinRttMs?: number;
  /** Link time (µs) the relay commits ahead of the bottleneck, where priority no longer applies. Default 0. */
  readonly sendAheadUs?: number;
  /** From this time (µs) the link carries this rate instead. */
  readonly capacityDrop?: { readonly atUs: number; readonly bps: number; readonly endUs?: number };
  /**
   * Drive buffer depth, stalls and freezes from a playhead instead of the
   * scripted buffer and late-frame stalls. Video that runs out leaves the
   * playhead moving on audio for `audioCarryUs`; then it stops.
   */
  readonly playhead?: { readonly startBufferUs: number; readonly audioCarryUs: number;
    /** LOC: a stall drops the backlog, and playback goes on from the next Group to arrive, as the player does. */
    readonly rejoinAfterStall?: boolean;
    /** LOC: show what the player passes to its decoder, refilled frames too, rather than all live video that arrives. */
    readonly fromDecoder?: boolean };
  /** LOC: an audio track shares the link with the video. */
  readonly audio?: boolean;
  /** Video waits while audio passes, as behind a lost packet. */
  readonly videoHold?: { readonly atUs: number; readonly endUs: number };
  /** A recovery's request for the next Group ends the Group being sent, as relays do. */
  readonly updateEndsGroup?: boolean;
  /** The past a switch asks for comes at this rate (b/s) beside the live video, rather than ahead of it. */
  readonly refillBps?: number;
  /** Its first picture comes at that rate too; otherwise it comes at link rate. */
  readonly refillKeyframePaced?: boolean;
  /** The Group a subscription joins part way never says that it ended. */
  readonly joinedGroupUnended?: boolean;
  /** Nor does this video Group. */
  readonly unendedGroup?: number;
  /** Wait this long for missing media, as after uneven arrivals, rather than what steady ones teach. */
  readonly gapTimeoutUs?: number;
  /** Times (µs) at which the audio pipeline skips late Groups, as it does when congestion delays audio too. */
  readonly audioSkipsAtUs?: readonly number[];
  /**
   * From this time (µs) the source is gone: the relay ends the playing video
   * subscription with PUBLISH_DONE, sends nothing more, and refuses every
   * new SUBSCRIBE (as a relay does while its upstream is unavailable).
   */
  readonly sourceGoneAtUs?: number;
  /** CMAF: the media element's playhead and buffered ranges (s), when the scenario needs them. */
  readonly element?: (nowUs: number) => { currentTime: number; buffered: Array<[number, number]> };
  /**
   * CMAF: a readable CMAF Header in the catalog (default), or opaque bytes —
   * a header the player cannot parse, which leaves it no delivery-lag signal.
   */
  readonly cmafHeader?: 'real' | 'opaque';
}

interface Run {
  readonly qualitySwitchCount: number;
  readonly elementRates: number[];
  /** Rung playing at the end of the run. */
  readonly finalTrack: string | undefined;
  /** Every committed switch, in order. */
  readonly switches: readonly { atUs: number; from: string; to: string; reason: string }[];
  /** Simulated time of each reported stall (µs). */
  readonly stallsAtUs: readonly number[];
  /** The player's bandwidth estimate at the end of the run (kbps). */
  readonly estimateKbps: number;
  /** Average rate the link actually carried over the run (kbps). */
  readonly carriedKbps: number;
  /** Switches that failed and rolled back. */
  readonly failedSwitches: readonly { atUs: number; from: string; to: string; error: string }[];
  /** Requests the player sent, as the relay saw them. */
  readonly unsubscribes: SourcePacedRelay['unsubscribes'];
  readonly subscribes: SourcePacedRelay['subscribes'];
  readonly updates: SourcePacedRelay['updates'];
  /** Requests the player attempted after the relay closed the session. */
  readonly rejectedAfterClose: number;
  /** Joining FETCHes the player sent. */
  readonly joiningFetches: SourcePacedRelay['joiningFetches'];
  readonly fills: SourcePacedRelay['fills'];
  readonly standaloneFetches: SourcePacedRelay['standaloneFetches'];
  readonly probes: readonly { atUs: number; result: string; estimateKbps: number | null; upshift: boolean;
    reason?: string; lowerBound?: boolean; nextProbeInMs?: number }[];
  readonly errors: readonly PlayerError[];
  readonly lastDeliveryUs: ReadonlyMap<string, number>;
  readonly recoveryReservations: number;
  readonly latency: readonly { atUs: number; latencyUs: number }[];
  readonly jumps: readonly number[];
  /** With `playhead`: spans with no new video frame shown. */
  readonly freezes: readonly { atUs: number; durationUs: number }[];
  /** With `playhead`: rung changes as shown on screen. */
  readonly shown: readonly { atUs: number; track: string }[];
}

async function flushMicrotasks(): Promise<void> {
  for (let i = 0; i < 20; i++) await Promise.resolve();
}

/**
 * Whether scenarios probe for upshift unless their config says otherwise.
 * Suites that pin downshift mechanics turn it off: an upshift on their
 * ample-link controls would change what they measure.
 */
let probeByDefault = true;
function withoutProbing(): void {
  beforeAll(() => { probeByDefault = false; });
  afterAll(() => { probeByDefault = true; });
}

async function runScenario(s: Scenario): Promise<Run> {
  // The player's own timers (switch deadlines, retry delays) run on simulated
  // time, advanced with the clock; otherwise a 60 s run would finish before
  // any of them fired.
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
  const relay = new SourcePacedRelay(s.capacityBps, catalogJson(s.packaging, s.cmafHeader, s.audio), s.packaging, s.contentScale, s.captureTimestamps,
    s.relayPriority, s.joiningFetch, s.draft, s.groupFrames, s.keyframeShare);
  relay.congestedUntilUs = s.congestedUntilUs ?? Infinity;
  relay.standaloneFetchMode = s.standaloneFetch ?? 'serve';
  relay.connectionMinRttMs = s.connectionMinRttMs;
  relay.sendAheadUs = s.sendAheadUs ?? 0;
  relay.capacityDrop = s.capacityDrop ?? null;
  relay.outage = s.outage ?? null;
  relay.videoHold = s.videoHold ?? null;
  relay.updateEndsGroup = s.updateEndsGroup ?? false;
  relay.refillBps = s.refillBps ?? Infinity;
  relay.refillKeyframePaced = s.refillKeyframePaced ?? false;
  relay.joinedGroupUnended = s.joinedGroupUnended ?? false;
  relay.unendedGroup = s.unendedGroup ?? null;
  let clockUs = 0;
  let firstVideoUs: number | null = null;
  const clock = { now: () => clockUs };
  const setClock = (us: number) => { clockUs = us; relay.nowUs = us; };
  const performanceClock = s.groupFrames === undefined ? undefined : vi.spyOn(performance, 'now').mockImplementation(() => clockUs / 1000);

  const renderer = {
    enqueue: vi.fn(), flush: vi.fn(), destroy: vi.fn(),
    onFirstFrame: null as (() => void) | null,
    onFrameRendered: null as ((ts: bigint, r: number) => void) | null,
    onStall: null as ((ms: number) => void) | null,
  };
  const decoder = {
    configure: vi.fn(),
    decode: vi.fn((chunk: { timestamp: number }) => {
      if (s.playhead?.fromDecoder) received.set(Math.round((chunk.timestamp - PUBLISHER_EPOCH_US) / FRAME_US), internals.subscribedTrack('video')?.name ?? '');
    }),
    flush: vi.fn(() => Promise.resolve()),
    reset: vi.fn(), queueDepth: 0, onFrame: null as any, onError: null as any, destroy: vi.fn(),
  };
  const received = new Map<number, string>();
  let rejoinFrom: number | null = null;
  let head: number | null = null, starvedUs = 0, stallReported = false, lastShown = -1, lastShownAtUs = 0;
  const freezes: { atUs: number; durationUs: number }[] = [], shown: { atUs: number; track: string }[] = [];
  const modelAheadUs = () => {
    if (head === null) return null;
    let i = Math.floor(head / FRAME_US);
    if (!received.has(i)) return 0;
    while (received.has(i)) i++;
    return i * FRAME_US - head;
  };
  /** One tick of the playhead model: play, carry on audio, stop, or cross a hole. */
  const stepPlayhead = () => {
    if (rejoinFrom !== null) {
      // A frame or two of the old rung can come first; go on from the first unbroken run.
      const next = [...received.keys()].filter(i => i >= rejoinFrom!).sort((a, b) => a - b)
        .find(i => Array.from({ length: REJOIN_FRAMES }, (_, n) => i + n + 1).every(n => received.has(n)));
      if (next === undefined) return;
      head = next * FRAME_US; rejoinFrom = null; starvedUs = 0; stallReported = false;
    }
    if (head === null) {
      const first = Math.min(...received.keys()), last = Math.max(...received.keys());
      if (received.size === 0 || (last - first) * FRAME_US < s.playhead!.startBufferUs) return;
      head = first * FRAME_US; lastShownAtUs = clockUs;
    }
    const at = Math.floor(head / FRAME_US);
    if (received.has(at)) {
      if (at !== lastShown) {
        if (clockUs - lastShownAtUs >= 250_000) freezes.push({ atUs: lastShownAtUs, durationUs: clockUs - lastShownAtUs });
        lastShown = at; lastShownAtUs = clockUs;
        if (shown.at(-1)?.track !== received.get(at)) shown.push({ atUs: clockUs, track: received.get(at)! });
      }
      starvedUs = 0; stallReported = false;
      head += TICK_US;
      return;
    }
    starvedUs += TICK_US;
    const next = [...received.keys()].filter(i => i > at).sort((a, b) => a - b)[0];
    // A LOC renderer goes by the clock: with a later picture decoded, a hole lasts as long as what is missing.
    if (starvedUs <= s.playhead!.audioCarryUs || (s.playhead!.fromDecoder && next !== undefined)) { head += TICK_US; return; }
    const stoppedUs = starvedUs - s.playhead!.audioCarryUs;
    // A narrow hole is crossed about a second after the stop, as in the lab.
    if (next !== undefined && stoppedUs >= 1_000_000) { head = next * FRAME_US; return; }
    if (stoppedUs >= 250_000 && !stallReported) {
      stallReported = true;
      if (s.playhead!.rejoinAfterStall) {
        const groupFrames = s.groupFrames ?? GOP_FRAMES;
        rejoinFrom = (Math.floor(Math.max(at, ...received.keys()) / groupFrames) + 1) * groupFrames;
      }
      // Nothing passed on so far is left to show; go on from what comes next.
      if (s.playhead!.fromDecoder) { received.clear(); rejoinFrom = at; }
      if (s.packaging === 'loc') renderer.onStall?.(stoppedUs / 1000); else mediaSource.onStall?.(stoppedUs / 1000);
    }
  };
  const elementRates: number[] = [];
  const mediaSource = {
    initialize: vi.fn(), appendChunk: vi.fn(), endOfStream: vi.fn(), reset: vi.fn(), destroy: vi.fn(),
    get mediaElement() {
      if (!s.element) return null;
      const { currentTime, buffered } = s.element(clockUs);
      return { currentTime, buffered: { length: buffered.length, start: (i: number) => buffered[i]![0], end: (i: number) => buffered[i]![1] } };
    },
    onFirstFrame: null as (() => void) | null,
    onError: null as ((e: Error) => void) | null,
    onStall: null as ((ms: number) => void) | null,
    changeType: vi.fn(() => Promise.resolve()),
    reserveSwitchRecovery: vi.fn(() => s.allowLiveRestart ? { activate: vi.fn(), revoke: vi.fn() } : null),
    setPlaybackRate: vi.fn((rate: number) => { elementRates.push(rate); }),
    getBufferAheadUs: vi.fn(() => firstVideoUs === null ? null : s.playhead ? modelAheadUs() : s.bufferAheadUs?.(clockUs) ?? null),
    // The highest group handed to the assembler stands in for what MSE committed.
    getCommittedGroupFloor: vi.fn((_mt: string, trackName: string) => assembledGroups.get(trackName)?.at(-1)),
  };
  const assembledGroups = new Map<string, bigint[]>();
  const assembler = {
    push: vi.fn((mediaType: string, trackName: string, groupId: bigint) => {
      if (mediaType !== 'video') return;
      const groups = assembledGroups.get(trackName) ?? [];
      if (groups.at(-1) !== groupId) groups.push(groupId);
      assembledGroups.set(trackName, groups);
    }),
    selectTrack: vi.fn(), getEpoch: () => null, reset: vi.fn(), destroy: vi.fn(),
  };

  const player = new MoqtPlayer({
    url: 'https://relay.example.com/moq',
    namespace: 'live/broadcast',
    createTransport: vi.fn(async () => ({}) as any),
    createConnection: () => relay.adapter as unknown as MoqtConnection,
    catalogBootstrap: 'subscribe',
    draftVersion: s.draft ?? 16,
    livenessTimeoutMs: 0, // This model advances media time, not the wall-clock liveness monitor.
    clock,
    abrUpshiftProbe: probeByDefault,
    ...s.playerConfig,
    ...(s.startLevel !== undefined ? { startLevel: s.startLevel } : {}),
    ...(s.packaging === 'loc'
      ? { createVideoDecoder: () => decoder, createRenderer: () => renderer,
          ...(s.audio ? { createAudioDecoder: () => ({ ...decoder, decode: vi.fn(), onData: null }) as any,
            createAudioOutput: () => ({ schedule: vi.fn(), flush: vi.fn(), destroy: vi.fn() }) as any } : {}) }
      : { createMediaSource: () => mediaSource as any, createCmafAssembler: callbacks => {
          const real = new CmafAssembler(callbacks);
          const push = real.push.bind(real);
          real.push = (...args) => { assembler.push(args[0], args[1], args[2]); return push(...args); };
          return real;
        } }),
  });
  const internals = player as unknown as {
    readVideoReceivedRate(): number | null;
    subscribedTrack(mediaType: 'video'): { name: string } | undefined;
    recoveryController: RecoveryController | null;
    videoPipeline: { gapDetector: { gapTimeoutUs: number } } | null;
    handlePipelineEvent(mediaType: 'audio', event: PlaybackEvent): void;
  };
  /** What the audio pipeline does on a skip: it asks the shared recovery policy and reports the answer. */
  const skipAudio = () => {
    const action = internals.recoveryController?.evaluate({ type: 'gap', groupId: 0n });
    if (action) internals.handlePipelineEvent('audio', { type: 'recovery', action });
  };

  const probes: Array<{ atUs: number; result: string; estimateKbps: number | null; upshift: boolean;
    reason?: string; lowerBound?: boolean; nextProbeInMs?: number }> = [];
  player.on('abr_probe', e => probes.push({ atUs: clockUs, result: e.result, estimateKbps: e.estimateKbps, upshift: e.upshift,
    ...(e.reason !== undefined ? { reason: e.reason } : {}), ...(e.lowerBound !== undefined ? { lowerBound: e.lowerBound } : {}),
    ...(e.nextProbeInMs !== undefined ? { nextProbeInMs: e.nextProbeInMs } : {}) }));
  const errors: PlayerError[] = [];
  player.on('error', event => { errors.push(event.error); });
  const lastDeliveryUs = new Map<string, number>();
  const switches: Array<{ atUs: number; from: string; to: string; reason: string }> = [];
  player.on('quality_switched', e => {
    switches.push({ atUs: clockUs, from: e.fromTrackName, to: e.toTrackName, reason: e.reason });
    s.onSwitch?.(player, clockUs, e.reason);
  });
  const failedSwitches: Array<{ atUs: number; from: string; to: string; error: string }> = [];
  player.on('quality_switch_failed', e => failedSwitches.push({ atUs: clockUs, from: e.fromTrackName, to: e.toTrackName, error: e.error.message }));

  // Playout model: a frame of the playing rung is due PLAYOUT_DELAY_US after
  // capture, plus all rebuffering so far. A late frame is a stall: playback
  // waits for it, then refills REBUFFER_US before resuming.
  const stallsAtUs: number[] = [];
  let playoutOffsetUs = PLAYOUT_DELAY_US;
  let rendered = 0n;
  let newestCaptureUs: number | null = null;
  const latency: { atUs: number; latencyUs: number }[] = [];
  const jumps: number[] = [];
  player.on('recovery_action', e => { if (e.action.type === 'jump_to_live' && e.action.trigger === 'latency') jumps.push(clockUs); });
  relay.onFrameDelivered = (trackName, captureUs) => {
    if (trackName === internals.subscribedTrack('video')?.name) newestCaptureUs = captureUs;
    firstVideoUs ??= clockUs;
    lastDeliveryUs.set(trackName, clockUs);
    if (trackName !== internals.subscribedTrack('video')?.name) return;
    if (s.playhead && !s.playhead.fromDecoder) received.set(Math.round(captureUs / FRAME_US), trackName);
    const lateUs = clockUs - (captureUs + playoutOffsetUs);
    if (lateUs > 0 && !s.playhead) {
      playoutOffsetUs += lateUs + REBUFFER_US;
      stallsAtUs.push(clockUs);
      const stallMs = (lateUs + REBUFFER_US) / 1000;
      if (s.packaging === 'loc') renderer.onStall?.(stallMs);
      else if (!s.suppressStallCallbacks) mediaSource.onStall?.(stallMs);
    }
    if (rendered === 0n) {
      if (s.packaging === 'loc') renderer.onFirstFrame?.();
      else mediaSource.onFirstFrame?.();
    }
    renderer.onFrameRendered?.(++rendered * BigInt(FRAME_US), clockUs);
  };

  await player.load();
  // An application starts playback; ABR and delivery measurement run only while playing.
  player.play();
  if (s.oracleEstimate) {
    internals.readVideoReceivedRate = () => s.capacityBps / 1000;
  }
  try {
    for (let t = TICK_US; t <= s.durationUs; t += TICK_US) {
      if (s.closeAtUs !== undefined && !relay.closed && t >= s.closeAtUs) relay.close();
      if (s.sourceGoneAtUs !== undefined && !relay.refuseSubscribes && t >= s.sourceGoneAtUs) relay.sourceGone();
      for (const selection of s.selections ?? []) {
        if (selection.atUs > t - TICK_US && selection.atUs <= t) {
          void player.selectVideoTrack(selection.track).catch(() => {});
        }
      }
      relay.advanceTo(t, setClock);
      vi.advanceTimersByTime(TICK_US / 1000);
      if (s.gapTimeoutUs !== undefined && internals.videoPipeline) {
        Object.assign(internals.videoPipeline, { adaptiveTolerance: null });
        internals.videoPipeline.gapDetector.gapTimeoutUs = s.gapTimeoutUs;
      }
      if (s.playhead) stepPlayhead();
      for (const at of s.audioSkipsAtUs ?? []) if (at > t - TICK_US && at <= t) skipAudio();
      player.tick();
      await flushMicrotasks();
      // Read the real shared timeline; the simulated renderer does not schedule frames.
      const sync = (player as unknown as { syncController: import('@openmoq/playback').SyncController | null }).syncController;
      if (sync?.hasReference && newestCaptureUs !== null && t % 500_000 < TICK_US) {
        const timing = sync.computeAudioRenderTime(BigInt(PUBLISHER_EPOCH_US + newestCaptureUs));
        if (timing) latency.push({ atUs: t, latencyUs: timing.renderTimeUs - newestCaptureUs });
      }
    }
    // A freeze the run ends in counts too.
    if (s.playhead && head !== null && clockUs - lastShownAtUs >= 250_000) freezes.push({ atUs: lastShownAtUs, durationUs: clockUs - lastShownAtUs });
    return {
      freezes, shown, errors, elementRates, lastDeliveryUs, latency, jumps, recoveryReservations: mediaSource.reserveSwitchRecovery.mock.calls.length,
      qualitySwitchCount: player.stats.qualitySwitchCount,
      finalTrack: internals.subscribedTrack('video')?.name,
      switches,
      stallsAtUs,
      estimateKbps: internals.readVideoReceivedRate() ?? 0,
      carriedKbps: relay.carriedBits / (s.durationUs / 1_000_000) / 1000,
      failedSwitches,
      unsubscribes: [...relay.unsubscribes], subscribes: relay.subscribes,
      updates: relay.updates,
      rejectedAfterClose: relay.rejectedAfterClose,
      joiningFetches: relay.joiningFetches,
      standaloneFetches: relay.standaloneFetches,
      probes,
      fills: relay.fills,
    };
  } finally {
    await player.destroy();
    performanceClock?.mockRestore();
    vi.useRealTimers();
  }
}

const rungIndex = (name: string | undefined) => LADDER.findIndex(r => r.name === name);
/** `quality: 'auto'` starts mid-ladder. */
const START = 'v1500';
const AMPLE_BPS = 30_000_000; // 5× the top rung
const SECONDS = (n: number) => n * 1_000_000;
/** A low-latency MSE buffer: thin because the player sits near the live edge. */
const LL_BUFFER = () => 300_000;

// ─── Scenarios ───────────────────────────────────────────────────────

describe('ABR under source-paced live delivery', () => {
  describe('harness', () => {
    it('paces delivery at capture rate: the link carries the encoding rate, not its capacity', async () => {
      const run = await runScenario({
        packaging: 'loc', capacityBps: AMPLE_BPS, durationUs: SECONDS(30), oracleEstimate: true,
      });
      // Held at the start rung for the first 15s (upshift stability window),
      // so the average sits between the start rung and the top — far below capacity.
      expect(run.carriedKbps).toBeGreaterThan(1_000);
      expect(run.carriedKbps).toBeLessThan(AMPLE_BPS / 1000 / 4);
      expect(run.stallsAtUs).toEqual([]);
    });
  });

  // Controls: same delivery, decision logic fed a correct bandwidth signal or
  // a genuine congestion signal. They pass today and must keep passing; they
  // are what make the known-defect cases below evidence about the estimator
  // rather than about the harness.
  describe('controls', () => {
    it('LOC: with a correct estimate, climbs to the top rung on an ample link', async () => {
      const run = await runScenario({
        packaging: 'loc', capacityBps: AMPLE_BPS, durationUs: SECONDS(60), oracleEstimate: true,
      });
      expect(run.finalTrack).toBe('v6000');
      expect(run.switches.map(sw => sw.to)).toEqual(['v3000', 'v6000']);
      expect(run.stallsAtUs).toEqual([]);
    });

    it('CMAF: with a correct estimate, a thin low-latency buffer on an ample link holds its rung', async () => {
      const run = await runScenario({
        packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(60),
        bufferAheadUs: LL_BUFFER, oracleEstimate: true, playerConfig: { abrUpshiftProbe: false },
      });
      expect(run.switches).toEqual([]);
      expect(run.finalTrack).toBe(START);
    });

    // The lag signal must not fire on what a bitrate comparison would misread.
    it.each([
      ['VBR content at 60% of its nominal bitrate, ample link', { capacityBps: AMPLE_BPS, contentScale: 0.6 }],
      ['v1500 on a 1.65 Mbps link (91% utilised)', { capacityBps: 1_650_000 }],
      ['v800 on a 1 Mbps link (80% utilised)', { capacityBps: 1_000_000, startLevel: 3 }],
    ] as const)('LOC: no downshift for %s', async (_label, sc) => {
      const run = await runScenario({ packaging: 'loc', durationUs: SECONDS(60), ...sc });
      expect(run.switches.filter(sw => rungIndex(sw.to) > rungIndex(sw.from))).toEqual([]);
      expect(run.stallsAtUs).toEqual([]);
    });

    it('CMAF: a thin low-latency buffer on an ample link does not downshift', async () => {
      const run = await runScenario({
        packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(60), bufferAheadUs: LL_BUFFER,
      });
      // Delivery lag shows the link keeping up despite the thin live-edge buffer.
      expect(run.switches.filter(sw => rungIndex(sw.to) > rungIndex(sw.from))).toEqual([]);
    });

    it('CMAF: a thin low-latency buffer on an ample link does not ratchet down', async () => {
      const run = await runScenario({
        packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(90), bufferAheadUs: LL_BUFFER,
      });
      // Sustained healthy delivery must not drive repeated downshifts.
      expect(run.stallsAtUs).toEqual([]);
      expect(rungIndex(run.finalTrack)).toBeLessThanOrEqual(rungIndex(START));
    });

    it('CMAF: the estimate is not below the rate actually received', async () => {
      // A healthy buffer, so the player stays on v1500 and only measures.
      const run = await runScenario({
        packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(30), bufferAheadUs: () => 2_000_000,
        playerConfig: { abrUpshiftProbe: false },
      });
      expect(run.finalTrack).toBe(START);
      // The estimate includes keyframes as well as smaller P-frames.
      expect(run.estimateKbps).toBeGreaterThanOrEqual(1_500 * 0.95);
    });
  });

  // Switching under congestion: request a lower rung while keeping the
  // outgoing subscription available as a fallback, even if the switch fails.
  describe('switching under congestion', () => {
    withoutProbing();
    const switchSubscribes = (run: Run) => run.subscribes.filter(sub => sub.trackName.startsWith('v')).slice(1);

    it.each([14, 16, 18, 22] as const)('draft %s requests a downshift while keeping the outgoing subscription forwarding', async draft => {
      for (const packaging of ['loc', 'cmaf'] as const) {
        const run = await runScenario({ packaging, draft, capacityBps: 1_000_000,
          durationUs: SECONDS(30), bufferAheadUs: LL_BUFFER });
        const target = switchSubscribes(run)[0]!;
        expect(target.trackName).toBe('v800');
        expect(target.atUs).toBeLessThan(SECONDS(10));
        // This assertion checks priority and Forward only; filter updates
        // from stall recovery are outside this test's scope.
        expect(run.updates.filter(u => u.options?.subscriberPriority !== undefined || u.options?.forward !== undefined)).toEqual([]);
        expect(run.errors.filter(error => error.severity === 'fatal')).toEqual([]);
        expect(run.lastDeliveryUs.get(run.finalTrack!)!).toBeGreaterThan(SECONDS(29));
        const healthy = await runScenario({ packaging, draft, capacityBps: AMPLE_BPS,
          durationUs: SECONDS(30), bufferAheadUs: LL_BUFFER });
        expect(healthy.switches).toEqual([]);
        expect(healthy.stallsAtUs).toEqual([]);
      }
    });

    for (const draft of [14, 16, 18, 22] as const) {
      for (const packaging of ['loc', 'cmaf'] as const) {
        it.each([undefined, 64, 200])(`draft ${draft} ${packaging}: a congested downshift lands with priority %s`, async subscriberPriority => {
          const scenario = { packaging, draft, durationUs: SECONDS(30), bufferAheadUs: LL_BUFFER,
            playerConfig: subscriberPriority === undefined ? {} : { subscriberPriority } };
          const healthy = await runScenario({ ...scenario, capacityBps: AMPLE_BPS });
          expect.soft(healthy.switches).toEqual([]);
          expect.soft(healthy.stallsAtUs).toEqual([]);
          expect.soft(healthy.failedSwitches).toEqual([]);
          expect.soft(healthy.finalTrack).toBe(START);
          const run = await runScenario({ ...scenario, capacityBps: 1_000_000 });
          const outgoing = run.subscribes.find(sub => sub.trackName === START)!;
          const target = switchSubscribes(run)[0]!;
          const adoption = run.switches[0]?.atUs ?? Infinity;
          const priority = BigInt((subscriberPriority ?? 128) - 1);
          expect.soft(target.options.subscriberPriority).toBe(priority);
          if (draft === 22) {
            expect.soft(target.options.fill.subscriberPriority).toBe(Number(priority));
            expect.soft(run.fills.map(fill => fill.requestId)).toContain(target.requestId);
          } else {
            const history = run.joiningFetches.filter(fetch => fetch.options.joiningRequestId === target.requestId);
            expect.soft(history).toHaveLength(1);
            expect.soft(history[0]?.options.subscriberPriority).toBe(priority);
          }
          // A declined recovery reservation must never be hidden by a permissive mock.
          expect.soft(run.recoveryReservations).toBe(0);
          expect.soft(target.trackName).toBe('v800');
          expect.soft(run.switches.map(sw => [sw.from, sw.to])).toEqual([[START, 'v800']]);
          expect.soft(run.failedSwitches).toEqual([]);
          expect.soft(run.finalTrack).toBe('v800');
          expect.soft(run.updates.filter(u => u.requestId === outgoing.requestId
            && u.atUs >= target.atUs && u.atUs < adoption)).toEqual([]);
          expect.soft(run.updates.filter(u => u.atUs >= adoption)).toEqual([]);
          expect.soft(run.errors.filter(error => error.severity === 'fatal')).toEqual([]);
          expect.soft(run.lastDeliveryUs.get('v800') ?? 0).toBeGreaterThan(SECONDS(29));
        });
      }
    }

    it.each([
      { subscriberPriority: 0, expected: [0, 0, 0, 0, 0] },
      { subscriberPriority: 1, expected: [1, 1, 1, 1, 1] },
      { subscriberPriority: 64, expected: [64, 63, 63, 64, 63] },
      { subscriberPriority: 64, audioSubscriberPriority: 63, expected: [64, 64, 64, 64, 64] },
      { subscriberPriority: 64, audioSubscriberPriority: 255, expected: [64, 64, 64, 64, 64] },
    ])('priority boundaries and up-switch reset: %o', async ({ expected, ...playerConfig }) => {
      const run = await runScenario({ packaging: 'loc', draft: 22, capacityBps: AMPLE_BPS,
        durationUs: SECONDS(25), playerConfig, selections: [
          { atUs: SECONDS(4), track: 'v800' }, { atUs: SECONDS(9), track: 'v400' },
          { atUs: SECONDS(14), track: START }, { atUs: SECONDS(19), track: 'v800' },
        ] });
      expect(run.failedSwitches).toEqual([]);
      expect(run.switches.map(sw => sw.to)).toEqual(['v800', 'v400', START, 'v800']);
      expect(run.subscribes.filter(sub => sub.trackName.startsWith('v'))
        .map(sub => Number(sub.options?.subscriberPriority ?? 128))).toEqual(expected);
      expect(run.updates).toEqual([]);
    });

    it('after the relay closes the session, ABR stops requesting switches', async () => {
      // An opaque CMAF Header leaves no lag signal, so the thin buffer keeps
      // asking for a downshift; the reconnect is far off, so the closed
      // session stays current for the remainder of the scenario.
      const run = await runScenario({
        packaging: 'cmaf', capacityBps: 1_000_000, durationUs: SECONDS(30), bufferAheadUs: LL_BUFFER,
        cmafHeader: 'opaque', closeAtUs: SECONDS(3), playerConfig: { reconnectDelayMs: 60_000 },
      });
      expect(run.rejectedAfterClose).toBe(0);
    });
  });

  // Known defects. Each states the DESIRED behaviour and is marked `it.fails`
  // because today's player violates it; remove `.fails` as the fix lands. The
  // controls above use the same harness, so a broken harness cannot hide here.
  describe('known defects (it.fails until fixed)', () => {
    it.fails('#1 estimator: measures link capacity, not the encoding rate', async () => {
      const run = await runScenario({ packaging: 'loc', capacityBps: AMPLE_BPS, durationUs: SECONDS(30) });
      // Today: exactly the 1500 kbps being sent, against 30 000 kbps available.
      expect(run.estimateKbps).toBeGreaterThan(AMPLE_BPS / 1000 / 2);
    });
  });

  // Upshift by probing: a low-priority FETCH of the playing rung's newest
  // complete group shows spare capacity the source-paced live rate cannot.
  describe('upshift probing', () => {
    const downs = (run: Run) => run.switches.filter(sw => rungIndex(sw.to) > rungIndex(sw.from));

    it.each([14, 16, 18, 22] as const)('draft %i: LOC and CMAF climb to the top rung on an ample link', async draft => {
      for (const packaging of ['loc', 'cmaf'] as const) {
        const run = await runScenario({ packaging, draft, capacityBps: AMPLE_BPS, durationUs: SECONDS(40), bufferAheadUs: LL_BUFFER });
        expect.soft(run.switches.map(sw => sw.to), packaging).toEqual(['v3000', 'v6000']);
        expect.soft(run.switches[0]?.atUs ?? Infinity, packaging).toBeLessThan(SECONDS(8));
        expect.soft(run.stallsAtUs, packaging).toEqual([]);
        expect.soft(run.failedSwitches, packaging).toEqual([]);
        expect.soft(run.errors.filter(error => error.severity === 'fatal'), packaging).toEqual([]);
        // Each probe asked for the playing rung at the lowest priority, after the keyframe.
        for (const fetch of run.standaloneFetches) {
          expect.soft(fetch.options.subscriberPriority).toBe(255n);
          expect.soft(fetch.options.startObject).toBe(1n);
        }
      }
    });

    it('probes the previous group, capped, and falls back to the current group on a relay that keeps one', async () => {
      const groupOf = (atUs: number) => BigInt(Math.floor(atUs / FRAME_US / GOP_FRAMES));
      const full = await runScenario({ packaging: 'loc', capacityBps: AMPLE_BPS, durationUs: SECONDS(40), bufferAheadUs: LL_BUFFER });
      expect(full.switches.map(sw => sw.to)).toEqual(['v3000', 'v6000']);
      expect(full.standaloneFetches.length).toBeGreaterThan(0);
      for (const fetch of full.standaloneFetches) {
        // The group before the one being published, from its second object, up
        // to the burst cap or the whole group.
        expect(fetch.options.startGroup).toBe(groupOf(fetch.atUs) - 1n);
        expect(fetch.options.endGroup).toBe(fetch.options.startGroup);
        expect(fetch.options.startObject).toBe(1n);
        const end = Number(fetch.options.endObject);
        expect(end === 0 || (end >= 3 && end < GOP_FRAMES)).toBe(true);
      }

      const one = await runScenario({ packaging: 'loc', capacityBps: AMPLE_BPS, durationUs: SECONDS(40), bufferAheadUs: LL_BUFFER,
        standaloneFetch: 'current-group-only' });
      expect(one.switches.map(sw => sw.to)).toEqual(['v3000', 'v6000']);
      expect(one.stallsAtUs).toEqual([]);
      expect(one.probes[0]?.result).toBe('inconclusive');
      expect(one.standaloneFetches[0]!.options.startGroup).toBe(groupOf(one.standaloneFetches[0]!.atUs) - 1n);
      for (const fetch of one.standaloneFetches.slice(1)) expect(fetch.options.startGroup).toBe(groupOf(fetch.atUs));
    });

    it('steps up only as far as the link allows (5 Mbps: v3000, not v6000)', async () => {
      const run = await runScenario({ packaging: 'loc', capacityBps: 5_000_000, durationUs: SECONDS(90) });
      expect(run.switches.map(sw => sw.to)).toEqual(['v3000']);
      expect(run.stallsAtUs).toEqual([]);
      expect(run.probes.filter(p => p.upshift)).toHaveLength(1);
    });

    it('holds below the headroom (v1500 on 2.5 Mbps) and backs off', async () => {
      const run = await runScenario({ packaging: 'loc', capacityBps: 2_500_000, durationUs: SECONDS(90) });
      expect(run.switches).toEqual([]);
      expect(run.stallsAtUs).toEqual([]);
      // 10 s, 20 s, 40 s backoff after the first probe at ~3 s.
      expect(run.probes.length).toBeGreaterThan(0);
      expect(run.probes.length).toBeLessThanOrEqual(4);
      expect(run.probes.every(p => !p.upshift)).toBe(true);
    });

    it('an empty MSE reading just after a probe upshift does not cascade downshifts', async () => {
      // CMAF upshifts to v3000 at ~5.5 s on this link; MSE then reads empty for
      // a second while the new rung's media lands, with no stall reported.
      const run = await runScenario({ packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(20),
        bufferAheadUs: now => now > 5_600_000 && now < 6_600_000 ? 0 : 300_000 });
      expect(run.switches[0]?.to).toBe('v3000');
      expect(run.switches.filter(sw => rungIndex(sw.to) > rungIndex(sw.from))).toEqual([]);
    });

    it('climbs from the bottom rung: a small partial group still proves capacity', async () => {
      // VBR content at 40% of nominal: a probe range of ~10-20 kB, as on a
      // short-GOP bottom rung.
      const run = await runScenario({ packaging: 'loc', capacityBps: AMPLE_BPS, durationUs: SECONDS(40), startLevel: 4, contentScale: 0.4 });
      expect(run.switches[0]).toMatchObject({ from: 'v400', to: 'v800' });
      expect(run.stallsAtUs).toEqual([]);
    });

    // A sub-360p bottom rung as low-bitrate encoders produce it: half of each
    // group in the keyframe (which a probe skips), at 40% of nominal (~160 kb/s).
    const lowRung = { packaging: 'loc' as const, startLevel: 4, contentScale: 0.4, keyframeShare: 0.5, durationUs: SECONDS(40) };

    it('a sub-360p bottom rung with a heavy keyframe still climbs on an ample link', async () => {
      const run = await runScenario({ ...lowRung, capacityBps: AMPLE_BPS });
      expect(run.switches[0]).toMatchObject({ from: 'v400', to: 'v800' });
      expect(run.switches[0]!.atUs).toBeLessThan(SECONDS(15));
      expect(run.stallsAtUs).toEqual([]);
    });

    it('a sub-360p bottom rung holds on a link that cannot carry the next rung', async () => {
      // The step is judged on v800's catalogued 800 kb/s: 1.3x needs 1040 kb/s.
      const run = await runScenario({ ...lowRung, capacityBps: 400_000 });
      expect(run.switches).toEqual([]);
      expect(run.stallsAtUs).toEqual([]);
    });

    it('a relay that refuses the probe FETCH leaves playback alone', async () => {
      const run = await runScenario({ packaging: 'loc', capacityBps: AMPLE_BPS, durationUs: SECONDS(60), standaloneFetch: 'refuse' });
      expect(run.switches).toEqual([]);
      expect(run.stallsAtUs).toEqual([]);
      expect(run.errors).toEqual([]);
      // The first refusal is of the previous group: it says nothing about the
      // link, so the next probe follows soon on the current group. Refusals
      // of that back off as usual.
      expect(run.probes[0]?.result).toBe('inconclusive');
      expect(run.probes.slice(1).every(p => p.result === 'failed')).toBe(true);
      expect(run.probes.length).toBeLessThanOrEqual(4);
    });

    // A relay that accepts the probe FETCH and sends nothing, as a low-priority
    // FETCH gets on a full link. With the connection's round trip known, the
    // probe waits three round trips for its first object, not a fixed second.
    it.each([
      ['unknown', undefined, 1000],
      ['700 ms', 700, 2100],
    ] as const)('a probe that gets no data, with the path round trip %s, fails at the scaled wait', async (_name, connectionMinRttMs, waitMs) => {
      const run = await runScenario({ packaging: 'loc', capacityBps: AMPLE_BPS, durationUs: SECONDS(20), standaloneFetch: 'silent',
        ...(connectionMinRttMs !== undefined ? { connectionMinRttMs } : {}) });
      expect(run.probes[0]).toMatchObject({ result: 'failed', upshift: false, reason: `no probe data within ${waitMs} ms`,
        nextProbeInMs: DEFAULT_UPSHIFT_PROBE_OPTIONS.initialBackoffUs / 1000 });
      expect(run.switches).toEqual([]);
      expect(run.errors).toEqual([]);
    });

    it('a measured probe reports whether its estimate is a lower bound', async () => {
      const run = await runScenario({ packaging: 'loc', capacityBps: AMPLE_BPS, durationUs: SECONDS(20) });
      const measured = run.probes.find(p => p.result === 'measured');
      expect(measured).toBeDefined();
      expect(typeof measured!.lowerBound).toBe('boolean');
    });

    it('after congestion clears, probes climb back without a stall', async () => {
      const run = await runScenario({ packaging: 'loc', capacityBps: 700_000, congestedUntilUs: SECONDS(20), durationUs: SECONDS(90) });
      const firstUp = run.switches.findIndex(sw => rungIndex(sw.to) < rungIndex(sw.from));
      expect(downs(run).length).toBeGreaterThan(0);
      expect(firstUp).toBeGreaterThan(-1);
      expect(run.switches[firstUp]!.atUs).toBeGreaterThan(SECONDS(20));
      expect(run.stallsAtUs.filter(at => at > run.switches[firstUp]!.atUs)).toEqual([]);
    });

    it('a relay that ignores priority: an early decision keeps a 60%-utilised link stall-free', async () => {
      const run = await runScenario({ packaging: 'loc', capacityBps: 2_500_000, durationUs: SECONDS(60), relayPriority: false });
      expect(run.switches).toEqual([]);
      expect(run.stallsAtUs).toEqual([]);
    });

    // On a path where the relay's priority stops at a queue in the network (a
    // shaper's buffer), a probe's burst delays the live media queued behind
    // it, and the delivery trend still reads that after the probe settles.
    // Without the post-probe wait, each held probe here was followed about a
    // second later by a trend downshift, and the next probe climbed back: a
    // v1500 / v800 cycle every ~25 s, as on a 2 Mbps, 650 ms lab path.
    it.each([
      ['1.9 Mbps, 650 ms', 1_900_000, 650],
      ['2.1 Mbps, 650 ms', 2_100_000, 650],
      ['2.1 Mbps, no round-trip statistics', 2_100_000, undefined],
    ] as const)('a held probe behind a network queue costs no rung (%s)', async (_name, capacityBps, connectionMinRttMs) => {
      const run = await runScenario({ packaging: 'loc', capacityBps, durationUs: SECONDS(90), sendAheadUs: 600_000,
        ...(connectionMinRttMs !== undefined ? { connectionMinRttMs } : {}) });
      expect(run.probes.length).toBeGreaterThan(1);
      expect(run.probes.every(p => !p.upshift)).toBe(true);
      expect(downs(run)).toEqual([]);
      // Known limitation: the first probe, a few seconds in, can still stall a
      // thin startup buffer once (the wait covers the trend, not the buffer).
      expect(run.stallsAtUs.filter(at => at > SECONDS(10))).toEqual([]);
    });

    // The wait must not hide real congestion for long. A drop just after a
    // held probe is at first indistinguishable from the burst draining, so the
    // downshift can come later than without the probe, but within the wait's
    // limit (one round trip plus five seconds), and with no more stalls.
    it('a real drop just after a held probe still downshifts within the wait', async () => {
      const steady = { packaging: 'loc', capacityBps: 2_100_000, durationUs: SECONDS(60), sendAheadUs: 600_000,
        connectionMinRttMs: 650 } as const;
      // The drop follows a held probe by 0.4 s, wherever the schedule puts that probe.
      const held = (await runScenario(steady)).probes.find(p => p.atUs > SECONDS(30))!;
      expect(held.upshift).toBe(false);
      const dropUs = held.atUs + 400_000;
      const scenario = { ...steady, durationUs: dropUs + SECONDS(24), capacityDrop: { atUs: dropUs, bps: 900_000 } } as const;
      const probed = await runScenario(scenario);
      const unprobed = await runScenario({ ...scenario, playerConfig: { abrUpshiftProbe: false } });
      const heldAt = probed.probes.find(p => p.atUs > SECONDS(30))?.atUs;
      expect(heldAt).toBe(held.atUs);
      expect(downs(unprobed).length).toBeGreaterThan(0);
      const firstDown = downs(probed).find(sw => sw.atUs > dropUs);
      expect(firstDown).toBeDefined();
      // Decided by the end of the wait; the switch itself then takes ~2.5 s here.
      expect(firstDown!.atUs).toBeLessThan(heldAt! + 650_000 + SECONDS(5) + SECONDS(3));
      const after = (run: typeof probed) => run.stallsAtUs.filter(at => at > dropUs).length;
      expect(after(probed)).toBeLessThanOrEqual(after(unprobed));
    });

    // Known limitation: the probe relies on the relay sending it below live
    // media. A relay that sends in arrival order holds live media behind up to
    // `decideByUs` of probe, and at 91% utilisation the 9% headroom cannot
    // drain that before playout needs it.
    it('a relay that ignores priority on a near-saturated link: at most one stall per probe cycle', async () => {
      const run = await runScenario({ packaging: 'loc', capacityBps: 1_650_000, durationUs: SECONDS(60), relayPriority: false });
      expect(run.stallsAtUs.length).toBeLessThanOrEqual(1);
      expect(run.errors.filter(error => error.severity === 'fatal')).toEqual([]);
    });
  });
});

describe('LOC congestion that stalls playback', () => {
  // Each stall recovery resets the media clock. The lateness measured before
  // it must survive, or the congested link becomes the baseline and the
  // delivery trend reads as normal.
  it.each([14, 16, 18, 22] as const)('draft %i: still downshifts to a rung the link carries', async draft => {
    const run = await runScenario({ draft, packaging: 'loc', capacityBps: 700_000, durationUs: SECONDS(30) });
    const first = run.switches[0];
    expect(run.stallsAtUs.some(at => first !== undefined && at < first.atUs)).toBe(true);
    expect(first?.atUs).toBeLessThan(SECONDS(6));
    expect(run.switches.at(-1)?.to).toBe('v400');
    expect(run.stallsAtUs.filter(at => at > SECONDS(20))).toEqual([]);
    expect(run.errors.filter(error => error.severity === 'fatal')).toEqual([]);
  });
});

describe('a short dropout on a fast link', () => {
  const cases = ([18, 22] as const).flatMap(draft => [660, 750, 850, 950].map(ms => [draft, ms] as const));
  it.each(cases)('draft %i, %i ms: keeps the quality once delivery is back', async (draft, ms) => {
    const atUs = SECONDS(16.3);
    const run = await runScenario({ draft, packaging: 'loc', capacityBps: 30_000_000, outage: { atUs, endUs: atUs + ms * 1000 }, durationUs: SECONDS(30) });
    expect(run.stallsAtUs.some(at => at > atUs)).toBe(true);
    expect(run.switches.filter(s => s.atUs >= atUs)).toEqual([]);
  });
});

describe('LOC latency give-back after real simulated congestion', () => {
  // A probe-led upshift re-joins at the live edge, which would hide the
  // disabled control's standing latency.
  withoutProbing();
  it.each([14, 16, 18, 22] as const)('recovers on draft %i, with disabled and ample controls', async draft => {
    // Slow enough that the backlog passes the live-jump threshold before the
    // downshift takes effect.
    const scenario = { draft, packaging: 'loc' as const, capacityBps: 500_000,
      congestedUntilUs: SECONDS(30), durationUs: SECONDS(70) };
    const enabled = await runScenario(scenario);
    const disabled = await runScenario({ ...scenario, playerConfig: { liveJumpThresholdMs: 0 } });
    const ample = await runScenario({ ...scenario, capacityBps: AMPLE_BPS });
    const latencyAt69 = (run: Run) => run.latency.find(sample => sample.atUs >= SECONDS(69))!.latencyUs;
    expect(disabled.jumps).toEqual([]);
    expect(latencyAt69(disabled)).toBeGreaterThan(4_000_000);
    expect(ample.jumps).toEqual([]);
    expect(latencyAt69(ample)).toBeLessThan(100_000);
    expect.soft(latencyAt69(enabled)).toBeLessThan(1_000_000);
    expect(enabled.jumps).toHaveLength(1);
    expect(enabled.jumps[0]).toBeGreaterThan(enabled.stallsAtUs.at(-1)!);
    for (const run of [enabled, disabled, ample]) {
      expect(run.stallsAtUs.at(-1) ?? 0).toBeLessThan(SECONDS(45));
      expect(run.errors.filter(error => error.severity === 'fatal')).toEqual([]);
    }
  });
});

// Explicit opt-in, burst and default controls
// share a positive live catch-up witness.
it.each([14, 16, 18, 22] as const)('CMAF catch-up uses standing buffer, not burst refills (draft %i)', async draft => {
  const scenario = { packaging: 'cmaf' as const, draft, capacityBps: AMPLE_BPS, durationUs: SECONDS(15),
    playerConfig: { maxCatchUpRate: 1.05, autoQuality: false } };
  const burst = await runScenario({ ...scenario, bufferAheadUs: now => 500_000 + now % 600_000 });
  expect(burst.elementRates).toEqual([]);
  const off = await runScenario({ ...scenario, playerConfig: { maxCatchUpRate: 1, autoQuality: false }, bufferAheadUs: () => 2_500_000 });
  expect(off.elementRates).toEqual([]);
  const standing = await runScenario({ ...scenario, bufferAheadUs: now => now > SECONDS(5) ? 2_500_000 : 300_000 });
  expect(standing.elementRates).toEqual([1.05, 1]); // teardown restores the element
});

describe('when the source is gone', () => {
  // The relay ends the playing subscription and refuses every resubscribe
  // while its upstream is unavailable. The MSE buffer then empties, which
  // asks ABR for an emergency downshift on every tick; with no video
  // subscription to switch from, each attempt could only fail.
  it.each(['cmaf'] as const)('%s: does not retry an automatic switch on every tick', async packaging => {
    const select = vi.spyOn(MoqtPlayer.prototype, 'selectVideoTrack');
    try {
      const goneAtUs = SECONDS(10);
      const run = await runScenario({
        packaging, capacityBps: AMPLE_BPS, durationUs: SECONDS(14), sourceGoneAtUs: goneAtUs,
        bufferAheadUs: now => now < goneAtUs ? 300_000 : 0,
      });
      expect(run.subscribes.filter(sub => sub.atUs >= goneAtUs).length).toBeLessThanOrEqual(8);
      const attempts = select.mock.invocationCallOrder.length;
      // 4 s of 100 ms ticks would be 40 attempts; at most one per holdoff is allowed.
      expect(attempts).toBeLessThanOrEqual(6);
    } finally { select.mockRestore(); }
  });
});

describe('after a downshift', () => {
  // A committed CMAF downshift begins at the new rung's next keyframe, and its
  // first media takes a moment to append. Until then the playhead sits at the
  // old rung's edge with nothing visible ahead, so the buffer reads empty. In
  // the lab that reading started a second downshift 7-60 ms after the first
  // committed; the two switch holes back to back then froze video.
  it('cmaf: the empty reading before a committed downshift appends starts no second downshift', async () => {
    const run = await runScenario({
      packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(14), startLevel: 0,
      bufferAheadUs: now => now >= SECONDS(10) && now < SECONDS(10.8) ? 0 : 300_000,
    });
    const downs = run.switches.filter(sw => rungIndex(sw.to) > rungIndex(sw.from));
    expect(downs).toHaveLength(1);
    expect(downs[0]!.atUs).toBeLessThan(SECONDS(10.6));
    expect(run.stallsAtUs).toEqual([]);
  });

  it('cmaf: a manual commit clears the previous downshift append grace', async () => {
    let downshiftUs = 0;
    let manualUs = 0;
    const selectionErrors: unknown[] = [];
    const run = await runScenario({
      packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(12), startLevel: 0,
      bufferAheadUs: now => {
        if (manualUs) return 0;
        if (downshiftUs) return 300_000;
        return now >= SECONDS(10) ? 0 : 300_000;
      },
      onSwitch: (player, now, reason) => {
        if (!downshiftUs && reason === 'bandwidth') {
          downshiftUs = now;
          void player.selectVideoTrack('v6000').catch(error => selectionErrors.push(error));
        } else if (reason === 'manual') {
          manualUs = now;
          player.setAutoQuality(true);
        }
      },
    });
    expect(selectionErrors).toEqual([]);
    expect(run.switches.slice(0, 2)).toEqual([
      { atUs: downshiftUs, from: 'v6000', to: 'v3000', reason: 'bandwidth' },
      { atUs: manualUs, from: 'v3000', to: 'v6000', reason: 'manual' },
    ]);
    expect(downshiftUs).toBeGreaterThan(0);
    expect(manualUs).toBeGreaterThan(downshiftUs);
    expect(manualUs - downshiftUs).toBeLessThan(SECONDS(1));
    const next = run.subscribes.find(request => request.atUs > manualUs && request.trackName === 'v3000');
    expect(next).toBeDefined();
    // Empty coverage on the replacement rendition must act on the next tick.
    expect(next!.atUs - manualUs).toBeLessThanOrEqual(TICK_US);
    expect(run.failedSwitches).toEqual([]);
    expect(run.stallsAtUs).toEqual([]);
  });

  it('cmaf: a sustained empty buffer allows another downshift without a stall', async () => {
    const run = await runScenario({
      packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(13), startLevel: 0,
      bufferAheadUs: now => now >= SECONDS(10) ? 0 : 300_000,
    });
    const downs = run.switches.filter(sw => rungIndex(sw.to) > rungIndex(sw.from));
    expect(downs.length).toBeGreaterThanOrEqual(2);
    expect(run.stallsAtUs).toEqual([]);
  });
});

describe('a short video hole ahead of the playhead', () => {
  // A committed switch begins at the new rung's next keyframe, so video can
  // resume a fraction of a second past where the old rung ended. The buffer
  // reading at the old rung's edge is 0, but media is already buffered just
  // ahead and the media source crosses the hole; it is not starvation.
  it('cmaf: is not read as an empty buffer', async () => {
    const hole = (now: number) => now >= SECONDS(10) && now < SECONDS(11);
    const run = await runScenario({
      packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(14), startLevel: 1,
      bufferAheadUs: now => hole(now) ? 0 : 300_000,
      element: now => hole(now)
        ? { currentTime: 30.2, buffered: [[20, 30.2], [31, 33.8]] }
        : { currentTime: 30, buffered: [[20, 30.3]] },
    });
    expect(run.switches.filter(sw => rungIndex(sw.to) > rungIndex(sw.from))).toEqual([]);
  });

  it.each([30.2, 32.5])('cmaf: a wide hole remains empty at playhead %s', async (currentTime) => {
    const hole = (now: number) => now >= SECONDS(10) && now < SECONDS(11);
    const run = await runScenario({
      packaging: 'cmaf', capacityBps: AMPLE_BPS, durationUs: SECONDS(14), startLevel: 1,
      bufferAheadUs: now => hole(now) ? 0 : 300_000,
      element: now => hole(now)
        ? { currentTime, buffered: [[20, 30.2], [33, 35]] }
        : { currentTime: 30, buffered: [[20, 30.3]] },
    });
    expect(run.switches.filter(sw => rungIndex(sw.to) > rungIndex(sw.from)).length).toBeGreaterThanOrEqual(1);
  });
});


describe('downshift across a congested six-second Group', () => {
  it.each([18, 22] as const)('draft %s keeps one target request through the first timeout', async draft => {
    const run = await runScenario({ packaging: 'cmaf', draft, capacityBps: 1_000_000,
      groupFrames: 180, joiningFetch: 'stall', allowLiveRestart: true, durationUs: SECONDS(18),
      startLevel: 2, bufferAheadUs: now => now >= SECONDS(7) && now < SECONDS(13) ? 0 : 2_000_000,
      onSwitch: player => player.setAutoQuality(false),
    });
    const requests = run.subscribes.filter(sub => sub.trackName.startsWith('v')).slice(1);
    expect(requests).toHaveLength(1);
    const target = requests[0]!;
    expect(run.switches).toHaveLength(1);
    expect(run.qualitySwitchCount).toBe(1);
    const landing = run.switches[0]!;
    expect(target.atUs % SECONDS(6)).toBeLessThan(SECONDS(3));
    expect(landing.atUs - target.atUs).toBeGreaterThan(SECONDS(3));
    expect(landing.atUs - target.atUs).toBeLessThan(SECONDS(6));
    const nextGroupUs = (Math.floor(target.atUs / (180 * FRAME_US)) + 1) * 180 * FRAME_US;
    expect(landing.atUs).toBeGreaterThanOrEqual(nextGroupUs);
    expect(run.failedSwitches).toEqual([]);
    expect(run.errors).toEqual([]);
    expect(draft === 22 ? run.fills.filter(fill => fill.requestId === target.requestId)
      : run.joiningFetches.filter(fetch => fetch.options.joiningRequestId === target.requestId)).toHaveLength(1);
  });
});


describe('delivery trend across six-second Groups', () => {
  it.each([18, 22] as const)('draft %s withdraws a lag-led target until the attempt cooldown ends', async draft => {
    const durationUs = SECONDS(12.5);
    const run = await runScenario({ packaging: 'cmaf', draft, capacityBps: 2_000_000,
      groupFrames: 180, keyframeShare: 0.02, joiningFetch: 'stall', allowLiveRestart: true, durationUs,
      startLevel: 1, bufferAheadUs: () => 2_000_000, suppressStallCallbacks: true,
    });
    const requests = run.subscribes.filter(sub => sub.trackName.startsWith('v')).slice(1);
    expect(requests).toHaveLength(1);
    const target = requests[0]!;
    expect(target.trackName).toBe('v1500');
    // Observe almost the full default five-second cooldown, including the next Group start.
    expect(durationUs - target.atUs).toBeGreaterThan(SECONDS(4.8));
    expect(durationUs - target.atUs).toBeLessThan(SECONDS(5));
    const retirements = run.unsubscribes.filter(r => r.requestId === target.requestId);
    expect(retirements).toHaveLength(1);
    expect(retirements[0]!.atUs - target.atUs).toBeGreaterThanOrEqual(SECONDS(3));
    expect(retirements[0]!.atUs - target.atUs).toBeLessThanOrEqual(SECONDS(3) + TICK_US);
    expect(run.switches).toEqual([]);
    expect(run.qualitySwitchCount).toBe(0);
    expect.soft(run.failedSwitches).toEqual([]);
    expect.soft(run.errors).toEqual([]);
  });

  it.each([18, 22] as const)('draft %s withdraws when the delivery trend clears', async draft => {
    const run = await runScenario({ packaging: 'cmaf', draft, capacityBps: 2_000_000,
      groupFrames: 180, keyframeShare: 0.02, joiningFetch: 'stall', allowLiveRestart: true,
      durationUs: SECONDS(14), congestedUntilUs: SECONDS(8.5),
      startLevel: 1, bufferAheadUs: () => 2_000_000, suppressStallCallbacks: true,
    });
    const requests = run.subscribes.filter(sub => sub.trackName.startsWith('v')).slice(1);
    expect(requests).toHaveLength(1);
    const target = requests[0]!;
    const retirements = run.unsubscribes.filter(r => r.requestId === target.requestId);
    expect(retirements).toHaveLength(1);
    expect(retirements[0]!.atUs - target.atUs).toBeGreaterThanOrEqual(SECONDS(3));
    expect(retirements[0]!.atUs - target.atUs).toBeLessThan(SECONDS(3.05));
    expect(run.switches).toEqual([]);
    expect(run.failedSwitches).toEqual([]);
    expect(run.errors).toEqual([]);
  });

});

describe('downshift to a fitting rung', () => {
  const previous = LADDER;
  beforeAll(() => { LADDER = [{ name: 'p720', bitrateBps: 2_500_000 }, { name: 'p480', bitrateBps: 1_200_000 }, { name: 'p360', bitrateBps: 600_000 }]; });
  afterAll(() => { LADDER = previous; });
  const FIT = { margin: 0.9, windowMs: 800, excessMs: 300, retarget: true };
  const cutUs = 16_550_000;
  const run = (packaging: 'cmaf' | 'loc', bps: number, fit: object | boolean, afterUs = SECONDS(21)) => runScenario({ packaging, capacityBps: 20_000_000,
    durationUs: cutUs + afterUs, startLevel: 0, playhead: { startBufferUs: 550_000, audioCarryUs: 2_700_000 }, allowLiveRestart: true,
    sendAheadUs: 100_000, capacityDrop: { atUs: cutUs, bps }, playerConfig: { abrUpshiftProbe: true, abrDownshiftFit: fit } as any });
  const asked = (r: Awaited<ReturnType<typeof run>>) => r.subscribes.filter(q => q.atUs > cutUs);

  it.each(['cmaf', 'loc'] as const)('%s: `true` uses the default settings, and `false` moves one rung', async packaging => {
    const [on, explicit, off] = await Promise.all([true, DEFAULT_ABR_DOWNSHIFT_FIT, false].map(fit => run(packaging, 870_000, fit, SECONDS(10))));
    expect(asked(on!)[0]?.trackName).toBe('p360');
    const choices = (r: typeof on) => asked(r!).map(q => [q.atUs, q.trackName]);
    expect(choices(on)).toEqual(choices(explicit));
    expect(asked(off!)[0]?.trackName).toBe('p480');
  });

  it('judges by the received rate when the buffer empties before the lateness shows', async () => {
    const [without, starved] = [await run('cmaf', 870_000, FIT, SECONDS(6)), await run('cmaf', 870_000, { ...FIT, starved: true }, SECONDS(6))];
    expect(asked(without)[0]?.trackName).toBe('p480');
    expect(asked(starved).map(q => q.trackName)).toEqual(['p360']);
  });

  // With a thin buffer the first stall comes before the lateness has built up.
  const thin = (bps: number, fit: boolean) => runScenario({ packaging: 'loc', capacityBps: 20_000_000, durationUs: SECONDS(16.05) + SECONDS(12),
    startLevel: 0, playhead: { startBufferUs: 100_000, audioCarryUs: 250_000 }, allowLiveRestart: true, sendAheadUs: 100_000,
    capacityDrop: { atUs: SECONDS(16.05), bps }, playerConfig: { abrUpshiftProbe: true, abrDownshiftFit: fit } as any });

  it.each([[1_000_000, false], [1_000_000, true], [1_800_000, false], [1_800_000, true]] as const)(
    'loc: a stall does not hide the congestion behind it (%s b/s, fit %s)', async (bps, fit) => {
      const first = (await thin(bps, fit)).subscribes.find(q => q.atUs > SECONDS(16.05));
      expect(first).toBeDefined();
      expect(first!.atUs - SECONDS(16.05)).toBeLessThan(SECONDS(3));
    });

  it('loc: the quiet spell after a stall recovery does not send a pending downshift lower', async () => {
    // 1.8 Mb/s carries p480.
    const requests = (await thin(1_800_000, true)).subscribes.filter(q => q.atUs > SECONDS(16.05));
    expect(requests.map(q => q.trackName)).toEqual(['p480']);
  });

  it.each([600_000, 870_000, 1_000_000])('a recovery step does not raise a downshift under way (%s b/s)', async bps => {
    let stalls = 0;
    // The first stall after the cut asks for one rung below the playing one.
    const forced = await runScenario({ packaging: 'loc', capacityBps: 20_000_000, durationUs: cutUs + SECONDS(12), startLevel: 0,
      playhead: { startBufferUs: 550_000, audioCarryUs: 250_000 }, allowLiveRestart: true, sendAheadUs: 100_000, capacityDrop: { atUs: cutUs, bps },
      playerConfig: { abrUpshiftProbe: true, abrDownshiftFit: true, createRecoveryController: () => ({
        evaluate: (t: { type: string }) => t.type === 'stall' && ++stalls === 1 ? { type: 'reduce_quality', reason: 'test' } : { type: 'skip_forward' },
      }) } as any });
    expect(stalls).toBeGreaterThan(0);
    expect(asked(forced).map(q => q.trackName)).toEqual(['p360']);
    expect(forced.switches.filter(sw => sw.atUs > cutUs).map(sw => sw.to)).toEqual(['p360']);
  });

  it.each([0.05, 0.3, 0.55])('a recovery step goes straight to a rung the link carries (cut %s s into a Group)', async phase => {
    // The first stall comes within a second of the cut, before any other step down.
    const at = Math.round((16 + phase) * 1e6);
    let stalls = 0;
    const forced = await runScenario({ packaging: 'loc', capacityBps: 20_000_000, durationUs: at + SECONDS(14), startLevel: 0,
      playhead: { startBufferUs: 250_000, audioCarryUs: 250_000 }, allowLiveRestart: true, sendAheadUs: 100_000, capacityDrop: { atUs: at, bps: 870_000 },
      playerConfig: { abrUpshiftProbe: false, abrDownshiftFit: true, createRecoveryController: () => ({
        evaluate: (t: { type: string }) => t.type === 'stall' && ++stalls === 1 ? { type: 'reduce_quality', reason: 'test' } : { type: 'skip_forward' },
      }) } as any });
    const requests = forced.subscribes.filter(q => q.atUs > at);
    expect(requests.map(q => q.trackName)).toEqual(['p360']);
  });

  describe('a LOC stall with video quiet', () => {
    // As recorded on a link cut to 1 Mb/s: no video for most of a second from
    // soon after the cut, late audio still coming, and a relay that ends the
    // Group being sent when a recovery asks for the next one.
    const at = SECONDS(16.43), quiet = { atUs: at + 230_000, endUs: at + 1_070_000 };
    const stalling = async (link: Partial<Scenario>, skipsMs: readonly number[], fit = true, probe = false) => {
      const logs: string[] = [], log = (message: string, ...args: unknown[]) => { logs.push([message, ...args].join(' ')); };
      const r = await runScenario({ packaging: 'loc', audio: true, updateEndsGroup: true, groupFrames: 30, capacityBps: 20_000_000, durationUs: at + SECONDS(8),
        startLevel: 0, playhead: { startBufferUs: 120_000, audioCarryUs: 250_000, rejoinAfterStall: true }, allowLiveRestart: true, sendAheadUs: 100_000,
        audioSkipsAtUs: skipsMs.map(ms => at + ms * 1000), ...link,
        playerConfig: { abrUpshiftProbe: probe, abrDownshiftFit: fit, logger: { info: log, warn: log, error: log, debug() {} } } });
      return { asked: r.subscribes.filter(q => q.atUs > at).map(q => ({ track: q.trackName, ms: (q.atUs - at) / 1000 })), logs,
        failed: r.probes.filter(q => q.atUs > at && !q.upshift).map(q => q.nextProbeInMs!) };
    };
    const slow = { videoHold: quiet, capacityDrop: { atUs: at, bps: 1_000_000 } };

    it.each([['before', [620, 700]], ['just after', [860, 940]]] as const)('steps down at once when audio came too late to play %s it', async (_when, skips) => {
      const { asked, logs } = await stalling(slow, skips);
      expect(asked.map(q => q.track)).toEqual(['p360']);
      expect(asked[0]!.ms).toBeLessThan(1_000);
      expect(logs.some(line => line.startsWith('Recovery step to'))).toBe(true);
    });

    it('leaves the probe schedule as after any other downshift', async () => {
      // The first probe comes early for the rung passed over; failing it must not double the wait.
      const { failed, logs } = await stalling({ ...slow, durationUs: at + SECONDS(30) }, [620, 700], true, true);
      expect(logs).toContain('Quality reduced to %s (%dkbps) p360 600');
      expect(failed.length).toBeGreaterThanOrEqual(2);
      expect(failed[0]).toBeLessThan(10_000);
      expect(failed[1]).toBe(10_000);
    });

    it('waits for the delivery trend without the fit option', async () => {
      expect((await stalling(slow, [620, 700], false)).asked[0]!.ms).toBeGreaterThan(1_500);
    });

    it('keeps the quality when nothing at all came, and says why', async () => {
      const { asked, logs } = await stalling({ outage: quiet }, [1_075, 1_095]);
      expect(asked).toEqual([]);
      expect(logs.some(line => line.startsWith('Recovery after %s: no quality step') && line.includes('a stall'))).toBe(true);
    });

    it('keeps the quality when only video paused and audio is on time', async () => {
      expect((await stalling({ videoHold: quiet }, [])).asked).toEqual([]);
    });
  });

  describe('a recovery step set off by skipped audio Groups', () => {
    // Five gaps make the default policy lower the video quality.
    const skipping = (bps: number, lastSkipMs: number, quiet?: readonly [number, number]) => {
      // With a quiet spell, no keyframe just before the cut: it would still be in the rate up to an early stall.
      const at = SECONDS(quiet ? 16.3 : 16.05);
      return runScenario({ packaging: 'loc', capacityBps: 20_000_000, durationUs: at + SECONDS(14), startLevel: 0,
        playhead: { startBufferUs: 60_000, audioCarryUs: 250_000 }, allowLiveRestart: true, sendAheadUs: 100_000,
        capacityDrop: { atUs: at, bps }, ...(quiet ? { outage: { atUs: at + quiet[0] * 1000, endUs: at + quiet[1] * 1000 } } : {}),
        audioSkipsAtUs: [320, 240, 160, 80, 0].map(before => at + (lastSkipMs - before) * 1000),
        playerConfig: { abrUpshiftProbe: false, abrDownshiftFit: true },
      }).then(r => ({ asked: r.subscribes.filter(q => q.atUs > at).map(q => q.trackName) }));
    };

    it.each([550, 850])('goes straight to a rung the link carries while video arrives (%s ms after the cut)', async ms => {
      expect((await skipping(1_000_000, ms)).asked).toEqual(['p360']);
    });

    it('goes by the rate up to the stall once video has gone quiet', async () => {
      expect((await skipping(1_000_000, 950, [150, 1_100])).asked).toEqual(['p360']);
    });

    it('moves one rung where the link carries it', async () => {
      expect((await skipping(2_000_000, 850)).asked).toEqual(['p480']);
    });
  });

  describe('a LOC step down that asks for a Group already under way', () => {
    const late = async (startBufferUs: number, draft: 16 | 22) => {
      const at = SECONDS(16.5);
      const r = await runScenario({ packaging: 'loc', draft, audio: true, updateEndsGroup: true, groupFrames: 30, capacityBps: 20_000_000, durationUs: at + SECONDS(6),
        startLevel: 0, playhead: { startBufferUs, audioCarryUs: 250_000, rejoinAfterStall: true }, allowLiveRestart: true, sendAheadUs: 100_000,
        capacityDrop: { atUs: at, bps: 1_000_000 },
        ...(startBufferUs < 200_000 ? { videoHold: { atUs: at + 230_000, endUs: at + 900_000 }, audioSkipsAtUs: [620, 700].map(ms => at + ms * 1000) } : {}),
        playerConfig: { abrUpshiftProbe: false, abrDownshiftFit: true } });
      const asked = r.subscribes.find(q => q.atUs > at)!, switched = r.switches.find(q => q.atUs > at)!;
      return { r, asked, tookUs: switched.atUs - asked.atUs };
    };

    it.each([16, 22] as const)('draft %s: starts it from the keyframe while the rest of its past arrives', async draft => {
      expect((await late(700_000, draft)).tookUs).toBeLessThan(1_000_000);
    });

    it('keeps the request on its way when playback stalls before it lands', async () => {
      // The stall still moves the outgoing rung on, which frees the link.
      const { r, asked, tookUs } = await late(500_000, 22);
      const moved = r.updates.filter(u => u.atUs > asked.atUs && u.options.subscriptionFilter?.type === 'NextGroupStart').map(u => u.requestId);
      expect(moved.length).toBeGreaterThan(0);
      expect(moved).not.toContain(asked.requestId);
      expect(tookUs).toBeLessThan(900_000);
    });

    it('names the Group to go on from after a stall', async () => {
      const { asked, tookUs } = await late(120_000, 22);
      expect(asked.options.subscriptionFilter).toMatchObject({ type: 'AbsoluteStart' });
      expect(tookUs).toBeLessThan(800_000);
    });
  });

  describe('a LOC step down whose past comes far slower than live video', () => {
    // As recorded: the first picture came at once, the rest of the Group over seconds.
    const slow = async (phase: number, startBufferUs: number, refillBps: number, quietUntilMs: number) => {
      const at = Math.round((16 + phase) * 1e6);
      const r = await runScenario({ packaging: 'loc', draft: 22, audio: true, updateEndsGroup: true, groupFrames: 30, capacityBps: 20_000_000, durationUs: at + SECONDS(8),
        startLevel: 0, playhead: { startBufferUs, audioCarryUs: 250_000, rejoinAfterStall: true, fromDecoder: true }, allowLiveRestart: true, sendAheadUs: 100_000,
        capacityDrop: { atUs: at, bps: 1_000_000 }, videoHold: { atUs: at + 230_000, endUs: at + quietUntilMs * 1000 },
        audioSkipsAtUs: [620, 700].map(ms => at + ms * 1000), refillBps, joinedGroupUnended: true, playerConfig: { abrUpshiftProbe: false, abrDownshiftFit: true } });
      expect(r.finalTrack).toBe('p360');
      return r.freezes.filter(f => f.atUs + f.durationUs > at).reduce((sum, f) => sum + f.durationUs, 0);
    };

    it.each([[0.72, 120_000, 900], [0.57, 120_000, 900], [0.57, 500_000, 700]])(
      'goes on from the next Group rather than wait for it (cut %s s into a Group, %s µs held)', async (phase, held, quietMs) => {
        expect(await slow(phase, held, 150_000, quietMs)).toBeLessThan(2_100_000);
      });

    it('lets it finish when it is about to', async () => {
      const freezes: number[] = [];
      for (const phase of [0.02, 0.17, 0.32, 0.47, 0.62]) freezes.push(await slow(phase, 120_000, 300_000, 900));
      expect(Math.max(...freezes)).toBeLessThan(1_500_000);
    });
  });

  it('loc: a stall with video on time goes on from the next Group already here', async () => {
    // The playing Group never says that it ended, so the player waits for more of it.
    const r = await runScenario({ packaging: 'loc', audio: true, updateEndsGroup: true, groupFrames: 30, capacityBps: 20_000_000, durationUs: SECONDS(24), startLevel: 0,
      playhead: { startBufferUs: 60_000, audioCarryUs: 50_000, rejoinAfterStall: true, fromDecoder: true }, allowLiveRestart: true, unendedGroup: 20, gapTimeoutUs: 1_500_000,
      playerConfig: { abrUpshiftProbe: false, abrDownshiftFit: true } });
    const after = r.freezes.filter(f => f.atUs > SECONDS(20));
    expect(after).toHaveLength(1);
    expect(after[0]!.durationUs).toBeLessThan(600_000);
    expect(r.updates.filter(u => u.atUs > SECONDS(20))).toEqual([]);
    expect(r.finalTrack).toBe('p720');
  });

  describe('an empty buffer with no recent video to take a rate from', () => {
    // As recorded: nothing came for most of a second after the cut, so the first choice was one rung down.
    const emptied = async (link: Partial<Scenario>) => {
      const r = await runScenario({ packaging: 'cmaf', capacityBps: 20_000_000, durationUs: cutUs + SECONDS(8), startLevel: 0,
        playhead: { startBufferUs: 950_000, audioCarryUs: 2_700_000 }, allowLiveRestart: true, sendAheadUs: 100_000,
        ...link, playerConfig: { abrUpshiftProbe: false, abrDownshiftFit: true } });
      return r.subscribes.filter(q => q.atUs > cutUs).map(q => ({ track: q.trackName, ms: (q.atUs - cutUs) / 1000 }));
    };
    const silent = { atUs: cutUs + 50_000, endUs: cutUs + 1_400_000 };

    it.each([870_000, 1_000_000])('moves the step lower once video shows what the link carries (%s b/s)', async bps => {
      const asked = await emptied({ videoHold: silent, capacityDrop: { atUs: cutUs, bps } });
      expect(asked.map(q => q.track)).toEqual(['p480', 'p360']);
      expect(asked[1]!.ms - asked[0]!.ms).toBeLessThan(1_000);
    });

    it('keeps the step where the link carries it', async () => {
      expect((await emptied({ videoHold: silent, capacityDrop: { atUs: cutUs, bps: 2_000_000 } })).map(q => q.track)).toEqual(['p480']);
    });
  });

  it.each([['p720', 20_000_000], ['p480', 2_000_000]] as const)('loc: late audio does not lower %s while its video is on time', async (track, bps) => {
    const at = SECONDS(20.5);
    const r = await runScenario({ packaging: 'loc', audio: true, groupFrames: 30, capacityBps: bps, durationUs: at + SECONDS(6), startLevel: track === 'p720' ? 0 : 1,
      playhead: { startBufferUs: 250_000, audioCarryUs: 250_000 }, allowLiveRestart: true, sendAheadUs: 100_000,
      audioSkipsAtUs: [0, 80, 160, 240, 320].map(ms => at + ms * 1000), playerConfig: { abrUpshiftProbe: false, abrDownshiftFit: true } });
    expect(r.subscribes.filter(q => q.atUs > at)).toEqual([]);
    expect(r.finalTrack).toBe(track);
  });

  it('goes to the lowest rung when the link all but stops', async () => {
    const outage = await run('cmaf', 1, { ...FIT, starved: true }, SECONDS(3));
    expect(asked(outage)[0]?.trackName).toBe('p360');
  });

  it('checks a skipped rung early and returns to it when the link carries it', async () => {
    const [normal, early] = [await run('loc', 1_700_000, FIT), await run('loc', 1_700_000, { ...FIT, reprobeMs: 4_000 })];
    const back = (r: typeof normal) => { const q = asked(r); return q.find((x, i) => i > 0 && x.trackName === 'p480')!.atUs - q[0]!.atUs; };
    expect(back(normal)).toBeGreaterThan(SECONDS(15));
    expect(back(early)).toBeLessThan(SECONDS(10));
  });

  it('a failed early check does not delay the checks after it', async () => {
    const fit = { ...FIT, starved: true };
    const [normal, early] = [await run('loc', 870_000, fit), await run('loc', 870_000, { ...fit, reprobeMs: 4_000 })];
    const after = (r: typeof normal) => r.probes.filter(p => p.atUs > cutUs);
    expect(after(early)).toHaveLength(after(normal).length + 1);
    expect(after(early)[0]).toMatchObject({ upshift: false });
    expect(after(early)[1]!.atUs).toBe(after(normal)[0]!.atUs);
    expect(after(early)[1]!.nextProbeInMs).toBe(after(normal)[0]!.nextProbeInMs);
    expect(asked(early).map(q => q.trackName)).toEqual(['p360']);
  });
});

/**
 * Study of downshifts that go straight to the rung a cut link can carry. Not a
 * test: it runs only with RUNG_STUDY=<output file>, split by RUNG_SHARD=i/n.
 */
describe.skipIf(!process.env['RUNG_STUDY'])('study: downshift to a fitting rung', () => {
  const lab: readonly Rung[] = [{ name: 'p720', bitrateBps: 2_500_000 }, { name: 'p480', bitrateBps: 1_200_000 }, { name: 'p360', bitrateBps: 600_000 }];
  const previous = LADDER;
  beforeAll(() => { LADDER = lab; });
  afterAll(() => { LADDER = previous; });
  it('writes the matrix', async () => {
    const { appendFileSync, readFileSync } = await import('node:fs');
    const [shard, shards] = (process.env['RUNG_SHARD'] ?? '0/1').split('/').map(Number) as [number, number];
    const matrix = JSON.parse(readFileSync(process.env['RUNG_MATRIX']!, 'utf8')) as { name: string; fit?: object; scenario: Partial<Scenario> & { playerConfig?: object } }[];
    for (const [i, entry] of matrix.entries()) {
      if (i % shards !== shard) continue;
      const cutUs = entry.scenario.capacityDrop!.atUs;
      let row: object;
      try {
        const run = await runScenario({ packaging: 'cmaf', capacityBps: 20_000_000, durationUs: cutUs + SECONDS(14), startLevel: 0,
          playhead: { startBufferUs: 550_000, audioCarryUs: 2_700_000 }, allowLiveRestart: true, ...entry.scenario,
          playerConfig: { abrUpshiftProbe: false, ...entry.scenario.playerConfig, ...(entry.fit ? { abrDownshiftFit: entry.fit as any } : {}) } });
        const rel = (us: number) => Math.round((us - cutUs) / 1000);
        row = { freezes: run.freezes.filter(f => f.atUs > cutUs - SECONDS(1)).map(f => [rel(f.atUs), Math.round(f.durationUs / 1000)]), freezeMs: Math.round(run.freezes.filter(f => f.atUs > cutUs - SECONDS(1)).reduce((n, f) => n + f.durationUs, 0) / 1000),
          requests: run.subscribes.filter(q => q.atUs > cutUs).map(q => [rel(q.atUs), q.trackName]),
          commits: run.switches.filter(w => w.atUs > cutUs).map(w => [rel(w.atUs), w.to, w.reason]),
          shown: run.shown.filter(w => w.atUs > cutUs).map(w => [rel(w.atUs), w.track]), final: run.finalTrack,
          probes: run.probes.filter(q => q.atUs > cutUs).map(q => [rel(q.atUs), q.result, q.estimateKbps && Math.round(q.estimateKbps), q.upshift, q.nextProbeInMs ?? null]),
          failed: run.failedSwitches.length, fatal: run.errors.filter(e => e.severity === 'fatal').length };
      } catch (error) { row = { error: String(error) }; }
      appendFileSync(process.env['RUNG_STUDY']!, JSON.stringify({ name: entry.name, ...row }) + '\n');
    }
  }, 600_000);
});
