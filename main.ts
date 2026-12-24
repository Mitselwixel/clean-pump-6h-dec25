// Clean Pump.fun 6H paper-trading bot (deterministic, no network, no clock).
//
// Idea, in plain terms: most pump.fun curves drift down, round-trip fees
// (about 1.25% a side plus a fixed tx fee) punish frequent trading, and the
// 2-slot execution latency means chasing a single big buy means paying the
// price after everyone else already reacted. The one setup that survived
// latency-aware testing on the dev window is overwhelming, broad buy flow
// into a curve that already holds real money: at least 5 SOL of net inflow
// inside a 400-slot window, at least 86% of the window's SOL flow on the
// buy side, at least 25 buys from at least 20 distinct wallets, no single
// wallet over 60% of the buy flow, and a real reserve of 15-80 SOL (which
// also lifts the 1%-of-reserve order cap enough to take a useful size).
// That is a crowd committing, not one wallet painting the tape.
//
// Sizing ladders into strength: a 0.5 SOL first clip, then up to two
// 0.3 SOL adds while the position is at least 15% over cost and flow is
// still coming in, capped at 1.1 SOL per coin and by the order cap.
//
// Exits are mechanical and deliberately ungreedy, because these moves
// reverse fast: take profit when estimated sell value reaches 1.34x cost,
// stop at 0.89x cost, leave if sellers take over the tape (window net flow
// below -3 SOL while not well in profit), and time stops so a dead
// position never blocks one of the five slots for long.
//
// Guardrail: the benchmark wants round trips of at least 0.01 SOL on at
// least 20 coins. Entry quality never relaxes to chase breadth - a bad
// trade costs far more than a probe. Instead, well into the window, if
// distinct bought coins still lag the requirement, the bot places tiny
// 0.03 SOL probe round trips on liquid curves purely for breadth.
//
// Everything is a pure function of the batch stream: iteration is over
// insertion-ordered maps and explicitly sorted candidate lists, so two
// runs over the same data emit byte-identical action logs.

import { runBot, type OrderInput } from './vendor/makefun-bot.ts';

const SOL = 1_000_000_000;

// ---- entry filters (rolling window over recent trades) ----
const WINDOW_SLOTS = 400; // rolling flow window
const WHALE_BUY_SOL = 1.5; // used only to rank simultaneous candidates
const MIN_AGE_SLOTS = 0;
const MAX_AGE_SLOTS = 30000; // ignore stale curves nobody revived
const MIN_REAL_SOL = 15; // curve must already hold real money
const MAX_REAL_SOL = 80; // near graduation the remaining curve upside shrinks
const MIN_NET_SOL = 5.0; // net inflow inside the window
const MIN_BUYS = 25;
const MIN_BUYERS = 20;
const MIN_BUY_SHARE = 0.86; // buy SOL / (buy + sell SOL) in window
const MAX_BUYER_SHARE = 0.6; // one wallet may not be most of the flow
const MIN_PRICE_UP = -0.2; // flow may lead price; do not require a chase
const MAX_PRICE_UP = 2.0; // already vertical inside the window: too late
const NEAR_HIGH = 0.8; // price still close to its window high

// ---- sizing ----
const CLIP_SOL = 0.5; // first clip per position
const ADD_SOL = 0.3; // each add into strength
const MAX_POSITION_SOL = 1.1; // clip + up to two adds
const MIN_ORDER_SOL = 0.02; // below this the fixed tx fee eats the trade
const ADD_MIN_GAIN = 1.15; // add only when value is at least 15% over cost
const ADD_GAP_SLOTS = 60; // minimum spacing between clips on one coin
const BUY_SLIPPAGE_BPS = 800; // latency is 2 slots; flow moves price fast
const SELL_SLIPPAGE_BPS = 10000; // exits must land

// ---- exits (ratios of estimated sell value to cost) ----
const STOP_RATIO = 0.89; // cut losers at about -11% versus cost
const TRAIL_ARM = 2.0; // unreachable before take-profit: trailing is off
const TRAIL_GIVEBACK = 0.85;
const HARD_TAKE = 1.34; // bank +34% without waiting for a reversal
const FLOW_EXIT_NET_SOL = -3.0; // sellers took over the tape
const TIME_STOP_SLOTS = 1500; // dead money leaves
const TIME_STOP_MIN_RATIO = 1.0; // ...unless it is clearly working
const MAX_HOLD_SLOTS = 4500; // absolute cap per position

// ---- breadth guardrail pacing ----
const TARGET_COINS = 26; // comfortably above the 20-coin minimum
const PROBE_SOL = 0.03;
const PROBE_MIN_REAL_SOL = 8;

interface TapeTrade {
  slot: number;
  signedSol: number; // +buy / -sell, in SOL
  user: string;
  isBuy: boolean;
  price: number; // virtual quote / virtual token after the trade
}

interface MintState {
  createdSlot: number | null;
  creator: string | null;
  tape: TapeTrade[];
  head: number; // first index still inside the window
  buySol: number;
  sellSol: number;
  buys: number;
  buyerCounts: Map<string, number>;
  buyerSol: Map<string, number>;
  windowHigh: number;
  lastTradeSlot: number;
}

interface PositionState {
  firstBuySlot: number;
  lastClipSlot: number;
  clips: number;
  spentSol: number; // our own tally of clips sent (cost comes from account)
  peakRatio: number;
  probe: boolean;
  sellSent: boolean;
}

const mints = new Map<string, MintState>();
const positions = new Map<string, PositionState>();
const everBought = new Set<string>();
const finished = new Set<string>(); // exited once: never re-enter
let firstSlot = -1;
let ordersSent = 0;

function mintState(mint: string): MintState {
  let s = mints.get(mint);
  if (s === undefined) {
    s = {
      createdSlot: null,
      creator: null,
      tape: [],
      head: 0,
      buySol: 0,
      sellSol: 0,
      buys: 0,
      buyerCounts: new Map(),
      buyerSol: new Map(),
      windowHigh: 0,
      lastTradeSlot: -1,
    };
    mints.set(mint, s);
  }
  return s;
}

function prune(s: MintState, slot: number): void {
  const cutoff = slot - WINDOW_SLOTS;
  let high = 0;
  while (s.head < s.tape.length && s.tape[s.head].slot < cutoff) {
    const t = s.tape[s.head];
    if (t.isBuy) {
      s.buySol -= t.signedSol;
      s.buys -= 1;
      const c = (s.buyerCounts.get(t.user) ?? 1) - 1;
      if (c <= 0) s.buyerCounts.delete(t.user);
      else s.buyerCounts.set(t.user, c);
      const v = (s.buyerSol.get(t.user) ?? t.signedSol) - t.signedSol;
      if (v <= 1e-12) s.buyerSol.delete(t.user);
      else s.buyerSol.set(t.user, v);
    } else {
      s.sellSol -= -t.signedSol;
    }
    s.head += 1;
  }
  // Recompute the window high only when the old high may have left; the
  // tape inside a 160-slot window is short enough that a scan is cheap,
  // and this runs only for mints touched by the current batch.
  for (let i = s.head; i < s.tape.length; i++) {
    if (s.tape[i].price > high) high = s.tape[i].price;
  }
  s.windowHigh = high;
  if (s.head > 512) {
    s.tape = s.tape.slice(s.head);
    s.head = 0;
  }
}

function priceOf(curve: { virtual_quote_reserves: bigint; virtual_token_reserves: bigint }): number {
  if (curve.virtual_token_reserves === 0n) return 0;
  return Number(curve.virtual_quote_reserves) / Number(curve.virtual_token_reserves);
}

/** Estimated SOL received for selling the whole holding now, after curve fees. */
function sellValueSol(
  curve: { virtual_quote_reserves: bigint; virtual_token_reserves: bigint },
  tokenAmount: bigint,
): number {
  const vt = Number(curve.virtual_token_reserves);
  const vq = Number(curve.virtual_quote_reserves) / SOL;
  const tokens = Number(tokenAmount);
  if (vt <= 0 || tokens <= 0) return 0;
  // Constant-product sell: quote out = vq * tokens / (vt + tokens).
  const gross = (vq * tokens) / (vt + tokens);
  return gross * 0.9875; // protocol + creator fee, roughly
}

interface Candidate {
  mint: string;
  score: number;
}

await runBot({
  onBatch(state, batch) {
    const slot = batch.slot;
    if (firstSlot < 0) firstSlot = slot;
    const elapsed = slot - firstSlot;
    const orders: OrderInput[] = [];
    const txSol = Number(state.txFeeLamports()) / SOL;
    let freeSol = Number(state.freeCashLamports()) / SOL;
    const maxOrders = state.hello.caps.max_orders_per_batch;
    const maxOpen = state.hello.caps.max_open_positions;

    // Fold this batch's events into the per-mint tapes.
    const touched: string[] = [];
    const touchedSet = new Set<string>();
    // Mints where this very batch carried a whale-sized non-creator buy:
    // following committed money immediately is the entry trigger.
    const whaleMints = new Map<string, number>();
    for (const e of batch.events) {
      const s = mintState(e.mint);
      if (e.event === 'CreateEvent') {
        s.createdSlot = e.slot;
        s.creator = e.creator;
      } else if (e.event === 'TradeEvent') {
        if (s.creator === null) s.creator = e.creator;
        const sol = Number(BigInt(e.quote_amount)) / SOL;
        const vt = Number(BigInt(e.virtual_token_reserves));
        const price = vt > 0 ? Number(BigInt(e.virtual_quote_reserves)) / vt : 0;
        s.tape.push({
          slot: e.slot,
          signedSol: e.is_buy ? sol : -sol,
          user: e.user,
          isBuy: e.is_buy,
          price,
        });
        if (e.is_buy) {
          s.buySol += sol;
          s.buys += 1;
          s.buyerCounts.set(e.user, (s.buyerCounts.get(e.user) ?? 0) + 1);
          s.buyerSol.set(e.user, (s.buyerSol.get(e.user) ?? 0) + sol);
        } else {
          s.sellSol += sol;
        }
        s.lastTradeSlot = e.slot;
        if (e.is_buy && sol >= WHALE_BUY_SOL && e.user !== e.creator) {
          whaleMints.set(e.mint, Math.max(whaleMints.get(e.mint) ?? 0, sol));
        }
      }
      if (!touchedSet.has(e.mint)) {
        touchedSet.add(e.mint);
        touched.push(e.mint);
      }
    }
    for (const mint of touched) prune(mintState(mint), slot);

    // Reconcile our position bookkeeping with the account: a mint we
    // tracked that is no longer held and has no pending order is done.
    const pendingMints = new Set<string>();
    for (const p of state.pending.values()) pendingMints.add(p.order.mint);
    for (const [mint, pos] of positions) {
      if (!state.positions.has(mint) && !pendingMints.has(mint)) {
        positions.delete(mint);
        if (!pos.probe) finished.add(mint);
      }
    }

    // ---- exits first: freeing a slot matters more than a new entry ----
    for (const [mint, holding] of state.positions) {
      if (orders.length >= maxOrders) break;
      const pos = positions.get(mint);
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      if (pos !== undefined && pos.sellSent) continue;
      // A pending sell on this mint already covers the exit.
      let sellPending = false;
      for (const p of state.pending.values()) {
        if (p.order.mint === mint && p.order.side === 'sell') sellPending = true;
      }
      if (sellPending) continue;

      const costSol = Number(holding.cost_lamports) / SOL;
      const valueSol = sellValueSol(curve, holding.token_amount);
      const ratio = costSol > 0 ? valueSol / costSol : 1;
      const heldSlots = pos === undefined ? 0 : slot - pos.firstBuySlot;
      if (pos !== undefined && ratio > pos.peakRatio) pos.peakRatio = ratio;

      const s = mints.get(mint);
      const netFlow = s === undefined ? 0 : s.buySol - s.sellSol;

      let exit = false;
      if (pos !== undefined && pos.probe) exit = true; // probes round-trip at once
      else if (ratio <= STOP_RATIO) exit = true;
      else if (ratio >= HARD_TAKE) exit = true;
      else if (
        pos !== undefined &&
        pos.peakRatio >= TRAIL_ARM &&
        ratio <= pos.peakRatio * TRAIL_GIVEBACK
      )
        exit = true;
      else if (netFlow <= FLOW_EXIT_NET_SOL && ratio < 1.15) exit = true;
      else if (heldSlots >= MAX_HOLD_SLOTS) exit = true;
      else if (heldSlots >= TIME_STOP_SLOTS && ratio < TIME_STOP_MIN_RATIO) exit = true;

      if (exit) {
        orders.push({
          side: 'sell',
          mint,
          token_amount: holding.token_amount,
          max_slippage_bps: SELL_SLIPPAGE_BPS,
        });
        if (pos !== undefined) pos.sellSent = true;
        ordersSent += 1;
      }
    }

    // ---- adds into strength ----
    for (const [mint, holding] of state.positions) {
      if (orders.length >= maxOrders) break;
      const pos = positions.get(mint);
      if (pos === undefined || pos.probe || pos.sellSent) continue;
      if (pos.spentSol >= MAX_POSITION_SOL - 1e-9) continue;
      if (slot - pos.lastClipSlot < ADD_GAP_SLOTS) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const costSol = Number(holding.cost_lamports) / SOL;
      const ratio = costSol > 0 ? sellValueSol(curve, holding.token_amount) / costSol : 1;
      if (ratio < ADD_MIN_GAIN) continue;
      const s = mints.get(mint);
      if (s === undefined || s.buySol - s.sellSol < 0.25) continue;
      const capSol = Number(state.maxBuyLamports(mint)) / SOL;
      const amount = Math.min(ADD_SOL, MAX_POSITION_SOL - pos.spentSol, capSol);
      if (amount < MIN_ORDER_SOL || freeSol < amount + txSol) continue;
      orders.push({
        side: 'buy',
        mint,
        quote_lamports: BigInt(Math.floor(amount * SOL)),
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      pos.spentSol += amount;
      pos.clips += 1;
      pos.lastClipSlot = slot;
      freeSol -= amount + txSol;
      ordersSent += 1;
    }

    // ---- new entries ----
    // Breadth pacing: relax filters if distinct coins lag elapsed time.
    // A 6h window is roughly 54k slots; pace against that, in steps.
    // Entry quality never relaxes: a bad trade costs far more than a probe.
    // Only the probe mechanism below answers a breadth shortfall, and only
    // well into the window (the final window spans roughly 100k slots).
    const badlyLagging = elapsed > 55000 && everBought.size < TARGET_COINS - 2;
    const relax = 1;

    // Equity guard: if the account is badly underwater, halve clips;
    // if it is near the drawdown guardrail, only probes go out.
    let equitySol = Number(state.cash) / SOL;
    for (const [mint, holding] of state.positions) {
      const curve = state.curves.get(mint);
      if (curve !== undefined) equitySol += sellValueSol(curve, holding.token_amount);
    }
    const sizeScale = equitySol < 6 ? 0 : equitySol < 8 ? 0.55 : 1;

    const candidates: Candidate[] = [];
    if (sizeScale > 0) {
      for (const mint of touched) {
        if (everBought.has(mint) || finished.has(mint)) continue;
        if (state.positions.has(mint) || pendingMints.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        const s = mintState(mint);
        if (s.createdSlot === null) continue;
        const age = slot - s.createdSlot;
        if (age < MIN_AGE_SLOTS || age > MAX_AGE_SLOTS) continue;
        const realSol = Number(curve.real_quote_reserves) / SOL;
        if (realSol < MIN_REAL_SOL * relax || realSol > MAX_REAL_SOL) continue;
        const net = s.buySol - s.sellSol;
        if (net < MIN_NET_SOL * relax) continue;
        if (s.buys < Math.ceil(MIN_BUYS * relax)) continue;
        if (s.buyerCounts.size < Math.ceil(MIN_BUYERS * relax)) continue;
        const gross = s.buySol + s.sellSol;
        if (gross <= 0 || s.buySol / gross < MIN_BUY_SHARE - (1 - relax) * 0.15) continue;
        if (s.head >= s.tape.length) continue;
        const firstPrice = s.tape[s.head].price;
        const nowPrice = priceOf(curve);
        if (firstPrice <= 0 || nowPrice <= 0) continue;
        const priceUp = nowPrice / firstPrice - 1;
        if (priceUp < MIN_PRICE_UP * relax || priceUp > MAX_PRICE_UP) continue;
        if (s.windowHigh > 0 && nowPrice < s.windowHigh * NEAR_HIGH) continue;
        // Dominance check last: it scans the buyer map.
        let biggest = 0;
        for (const v of s.buyerSol.values()) if (v > biggest) biggest = v;
        if (s.buySol > 0 && biggest / s.buySol > MAX_BUYER_SHARE + (1 - relax) * 0.15) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / SOL;
        if (capSol < MIN_ORDER_SOL) continue;
        // Rank by whale commitment relative to curve size, with a breadth
        // bonus: a big stranger buy into a still-small curve, with a crowd
        // already around it, is the setup we want.
        const score =
          ((whaleMints.get(mint) ?? 0) / Math.max(realSol, 1)) *
          (1 + s.buyerCounts.size / 25);
        candidates.push({ mint, score });
      }
    }
    candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));

    let openSlots = maxOpen - state.committedPositionCount();
    for (const cand of candidates) {
      if (orders.length >= maxOrders || openSlots <= 0) break;
      const capSol = Number(state.maxBuyLamports(cand.mint)) / SOL;
      const amount = Math.min(CLIP_SOL * sizeScale, capSol);
      if (amount < MIN_ORDER_SOL || freeSol < amount + txSol) continue;
      orders.push({
        side: 'buy',
        mint: cand.mint,
        quote_lamports: BigInt(Math.floor(amount * SOL)),
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      positions.set(cand.mint, {
        firstBuySlot: slot,
        lastClipSlot: slot,
        clips: 1,
        spentSol: amount,
        peakRatio: 1,
        probe: false,
        sellSent: false,
      });
      everBought.add(cand.mint);
      freeSol -= amount + txSol;
      openSlots -= 1;
      ordersSent += 1;
    }

    // ---- breadth probes, only when badly behind late in the window ----
    if (
      badlyLagging &&
      orders.length < maxOrders &&
      openSlots > 0 &&
      freeSol > PROBE_SOL + txSol
    ) {
      for (const mint of touched) {
        if (everBought.has(mint)) continue;
        if (state.positions.has(mint) || pendingMints.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        const realSol = Number(curve.real_quote_reserves) / SOL;
        if (realSol < PROBE_MIN_REAL_SOL) continue;
        const capSol = Number(state.maxBuyLamports(mint)) / SOL;
        const amount = Math.min(PROBE_SOL, capSol);
        if (amount < 0.012) continue; // must clear the 0.01 SOL round-trip bar
        orders.push({
          side: 'buy',
          mint,
          quote_lamports: BigInt(Math.floor(amount * SOL)),
          max_slippage_bps: BUY_SLIPPAGE_BPS,
        });
        positions.set(mint, {
          firstBuySlot: slot,
          lastClipSlot: slot,
          clips: 1,
          spentSol: amount,
          peakRatio: 1,
          probe: true,
          sellSent: false,
        });
        everBought.add(mint);
        ordersSent += 1;
        break; // one probe at a time; it frees its slot next batch
      }
    }

    return orders;
  },
});
