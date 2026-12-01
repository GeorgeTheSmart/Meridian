# NSE rules implemented by Meridian

A broker app like Zerodha Kite does **not** match orders. It checks your funds and margin, then forwards the order to the exchange, and the exchange's matching engine does the matching. Meridian models that **exchange side**, following NSE Capital Market (cash equity) rules. This file lists each rule, where it lives in the code, and the source it was taken from. Anything simplified or left out is stated explicitly at the end.

All prices are integer **paise** at the API. Inside the books they are tick indices.

## Implemented

| NSE rule | Behaviour in Meridian | Code | Source |
|---|---|---|---|
| **Price-time priority** | Better price first, then earlier time. Trades print at the resting order's price. | `order_book.hpp` | [NSE trading system][ts] |
| **Tick size by price tier** | <₹250 → 0.01 · ₹250 to 1,000 → 0.05 · >1,000 to 5,000 → 0.10 · >5,000 to 10,000 → 0.50 · >10,000 to 20,000 → 1.00 · >20,000 → 5.00. Off-tick prices are rejected (`INVALID_TICK`). | `nse/instrument.hpp` `nse_tick_size` | [NSE/CMTR/67133][tick] (effective 15 Apr 2025) |
| **Daily price bands (circuit limits)** | Band = prev close ± X%. The lower limit is rounded up and the upper rounded down to the tick. Orders outside the band are rejected (`OUTSIDE_PRICE_BAND`). The band also bounds the flat price ladder. | `compute_bands`, `Exchange::check_price` | None (X% is per-security, configured in `InstrumentSpec`) |
| **Market lot** | Quantity and disclosed quantity must be lot multiples (`INVALID_LOT`). | `Exchange::new_order` | None |
| **Order types / validity** | LIMIT, MARKET, SL (stop-loss limit), SL-M (stop-loss market); DAY or IOC. | `Exchange::new_order` | [NSE trading system][ts] |
| **Stop-loss book** | SL/SL-M orders wait in a separate book. A buy stop fires when LTP ≥ trigger and a sell stop when LTP ≤ trigger. A buy SL needs trigger ≤ limit, and a sell SL needs trigger ≥ limit. | `nse/stop_book.hpp`, `Exchange::process_triggers` | [NSE trading system][ts] |
| **Triggered order's time priority** | It enters the regular book "with time of triggering as the time stamp". Cascades (one triggered stop moving LTP into the next trigger) are processed until nothing more fires. | `process_triggers` → `OrderBook::inject` | [NSE trading system][ts] |
| **Disclosed quantity** | Must be ≥ 10% of order quantity and ≤ the quantity, and is only allowed on limit orders. Only the disclosed slice appears in depth. When a slice fills, the next one is revealed **keeping the original time priority**. | `OrderBook::match` (reveal), `Exchange::new_order` (validation) | [Zerodha: DQ rules][dq1], [Zerodha: DQ priority][dq2] |
| **Market Price Protection** | A market order is rejected if the security hasn't traded today. It trades only within LTP × (1 ± X%). Any DAY remainder is cancelled if counter orders remain beyond the band; otherwise it is **passivated** at the best price on its own side, or at LTP if both sides are empty. An IOC remainder is cancelled. For SL-M, the band uses the LTP at the time of trigger. | `Remainder::Passivate`, `Exchange::mpp_bound` | [NSE/CMTR/54851][mpp] |
| **Self-trade prevention** | If an incoming order would match a resting order of the same client (the PAN in NSE), the incoming order's setting decides: **cancel passive** (default) or **cancel active**. The event says the order "could have resulted in self-trade". | `OrderBook::match`, `StpMode` | [NSE STPC FAQ][stp] |
| **Pre-open call auction (revised 7 Sep 2026)** | 9:00 to 9:05: market + limit orders. 9:05 until a random closure: limit orders only, and market orders can be neither modified nor cancelled. Then the book freezes. No SL, IOC or disclosed-quantity orders are allowed in pre-open. | `Exchange` session state machine | [Revised pre-open FAQ][po26], [NSE pre-open][po] |
| **Equilibrium (opening) price** | Chosen by maximum tradable quantity, then minimum imbalance, then closest to the previous close. If only market orders exist on both sides, the previous close is used. The EP becomes the open and the first LTP. | `nse/call_auction.hpp` | [Revised pre-open FAQ][po26] |
| **Auction matching sequence** | Market vs market (time priority), then market vs limit, then limit vs limit (price-time), all at the EP. | `AuctionBook::match` | [NSE pre-open][po] |
| **Unmatched pre-open orders** | Carried into the normal market with their original time priority. Market orders are carried as limits at the EP, or at the previous close if no price was discovered. | `Exchange::opening_auction` | [NSE pre-open][po] |
| **End of day** | Unexecuted DAY orders and pending stops are cancelled at close. | `Exchange::close_market` | None |
| **Market data** | LTP, last traded qty, OHLC, volume, average traded price (VWAP), total buy/sell qty, 5-level depth (price · orders · qty), circuit limits, and the indicative equilibrium price during pre-open. This is the same information a broker's market-depth window shows. | `Exchange::quote` | None |

## Simplified or not modelled (be upfront about these in interviews)

- **The "market pressure" auction tie-break.** NSE lists it as step 3, but its exact definition isn't public, so it's skipped. Any tie left after "closest to previous close" goes to the lower price.
- **Self-trade prevention inside the auction.** NSE applies STP in pre-open too, but an auction has no active/passive order, and NSE's exact handling there isn't modelled.
- **Stop already triggered at entry.** If a new SL order's trigger is already satisfied by the current LTP, Meridian releases it immediately. NSE's exact handling of this case (accept and trigger, or reject) wasn't verified.
- **The MPP band percentage.** NSE publishes X% in a separate circular, so it's a configurable `mpp_bps` (default 5%).
- **Closing price.** NSE's official close comes from the closing session (the last-30-minute VWAP, moving to a closing auction). Here, close = LTP.
- **Not modelled:** Limit Price Protection (LPP) on limit orders, dynamic price-band flexing, market-wide circuit breakers and halts, quantity-freeze limits, odd-lot / block-deal / special pre-open / closing auction sessions, F&O contracts, and clearing & settlement.
- **Broker-side features are out of scope by design:** funds and margin checks (RMS), AMO, GTT, cover/bracket orders, holdings and positions.
- **Clock.** Sessions are driven by explicit commands (`SessionAction`), not a wall clock, so the "random closure" time is chosen by the caller. That keeps every run deterministic and replayable.

[ts]: https://www.nseindia.com/static/products-services/equity-market-trading-system
[tick]: https://nsearchives.nseindia.com/content/circulars/CMTR67133.pdf
[mpp]: https://archives.nseindia.com/content/circulars/CMTR54851.pdf
[stp]: https://www.nseindia.com/trade/pan-based-self-trade-prevention-check-mechanisms-faqs
[dq1]: https://support.zerodha.com/category/trading-and-markets/general-kite/others-kite/articles/what-is-disclosed-quantity-feature-and-how-to-use-it
[dq2]: https://support.zerodha.com/category/trading-and-markets/kite-web-and-mobile/others/articles/what-is-disclosed-quantity-feature-and-how-to-use-it
[po]: https://www.nseindia.com/static/products-services/equity-market-pre-open
[po26]: https://yesinvest.in/standard-documents-and-policies/faqs/Pre-open-Auction-Session-FAQs.pdf
