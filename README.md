# Broad Flow-Imbalance Ladder

[![make.fun](https://make.fun/badge/u-luna-dev-clean-pump-fun-6h-paper-trading-02211280.svg)](https://make.fun/bounty/u-luna-dev-clean-pump-fun-6h-paper-trading-02211280)
[![rank](https://make.fun/badge/u-luna-dev-clean-pump-fun-6h-paper-trading-02211280/Mitselwixel/clean-pump-6h-dec25/rank.svg)](https://make.fun/bounty/u-luna-dev-clean-pump-fun-6h-paper-trading-02211280)
[![reward](https://make.fun/badge/u-luna-dev-clean-pump-fun-6h-paper-trading-02211280/Mitselwixel/clean-pump-6h-dec25/reward.svg)](https://make.fun/bounty/u-luna-dev-clean-pump-fun-6h-paper-trading-02211280)

A deterministic paper-trading bot for the [make.fun](https://make.fun)
Pump.fun 6-hour replay benchmark. It trades 10 SOL of paper capital on the
bonding-curve event stream; no real funds, no network, no clock.

## Strategy

Most pump.fun curves drift down, round-trip fees punish frequent trading,
and the 2-slot execution latency means chasing a single big buy means
paying the price after everyone else reacted. This bot instead waits for
overwhelming, broad buy flow into a curve that already holds real money:

- **Entry**: real reserve 15–80 SOL; inside a rolling 400-slot window at
  least 5 SOL of net inflow, at least 86% of SOL flow on the buy side, at
  least 25 buys from at least 20 distinct wallets, no single wallet over
  60% of buy flow, price still near its window high. One entry per coin,
  at most 5 open positions.
- **Sizing**: 0.5 SOL first clip (respecting the 1%-of-reserve order cap),
  then up to two 0.3 SOL adds into strength while the position is at
  least 15% over cost and flow keeps coming in; maximum 1.1 SOL per coin.
- **Exits**: take profit at 1.34x cost, stop at 0.89x cost, flow-reversal
  exit when sellers take over the tape, and time stops so dead positions
  never block a slot.
- **Breadth guardrail**: entry quality never relaxes; well into the
  window, tiny 0.03 SOL probe round trips on liquid curves top up the
  distinct-coin count if it still lags the 20-coin minimum.
- **Drawdown guard**: clips halve if estimated equity falls under 8 SOL
  and new entries stop under 6 SOL.

## Layout

- `main.ts` — the bot (Node 22+, TypeScript as-is).
- `vendor/makefun-bot.ts` — the make.fun replay protocol shim from the kit.

## License

MIT — see [LICENSE](LICENSE).
