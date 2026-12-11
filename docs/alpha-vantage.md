# Alpha Vantage compatibility

The API exposes the Alpha Vantage interface for the data this pipeline stores.
Two ways to call it:

- per-function: `GET /alphavantage/<FUNCTION>` (documented individually in `/openapi`)
- compatibility shim: `GET /query?function=<FUNCTION>` (ignores `apikey`)

Unsupported functions return HTTP 200 with `{ "Error Message": "..." }`, like
Alpha Vantage. Most time-series functions accept `datatype=csv`.

## Supported

| Group | Functions |
| --- | --- |
| Equity time series | `TIME_SERIES_INTRADAY`, `TIME_SERIES_DAILY`, `TIME_SERIES_DAILY_ADJUSTED`, `TIME_SERIES_WEEKLY`, `TIME_SERIES_WEEKLY_ADJUSTED`, `TIME_SERIES_MONTHLY`, `TIME_SERIES_MONTHLY_ADJUSTED` |
| Equity quotes | `GLOBAL_QUOTE`, `REALTIME_BULK_QUOTES`, `SYMBOL_SEARCH`, `LISTING_STATUS`, `MARKET_STATUS`, `TOP_GAINERS_LOSERS` |
| Indicators | `SMA`, `EMA`, `WMA`, `RSI`, `ATR`, `BBANDS`, `MACD` |
| Fundamentals | `INCOME_STATEMENT`, `BALANCE_SHEET`, `CASH_FLOW`, `EARNINGS`, `DIVIDENDS`, `SPLITS`, `INSIDER_TRANSACTIONS`, `INSTITUTIONAL_HOLDINGS` |
| Options | `REALTIME_PUT_CALL_RATIO`, `HISTORICAL_PUT_CALL_RATIO` |
| FX and crypto | `CURRENCY_EXCHANGE_RATE`, `FX_INTRADAY`, `FX_DAILY`, `FX_WEEKLY`, `FX_MONTHLY`, `CRYPTO_INTRADAY`, `DIGITAL_CURRENCY_DAILY`, `DIGITAL_CURRENCY_WEEKLY`, `DIGITAL_CURRENCY_MONTHLY` |
| Economic | `TREASURY_YIELD`, `CPI`, `INFLATION`, `UNEMPLOYMENT` |
| Commodities | `WTI`, `BRENT`, `NATURAL_GAS`, `COPPER`, `WHEAT`, `CORN`, `COTTON`, `SUGAR`, `COFFEE` |

## Not supported

These need data the pipeline does not collect, so they return the Alpha Vantage
error body rather than partial or fabricated data:

- News and sentiment: `NEWS_SENTIMENT`
- Company overview and calendars: `OVERVIEW`, `ETF_PROFILE`, `EARNINGS_CALENDAR`, `IPO_CALENDAR`
- Option chains: `REALTIME_OPTIONS`, `HISTORICAL_OPTIONS`
- Additional economic series: `REAL_GDP`, `REAL_GDP_PER_CAPITA`, `FEDERAL_FUNDS_RATE`, `RETAIL_SALES`, `DURABLES`, `NONFARM_PAYROLL`
- Other technical indicators (only the seven listed above are computed)
- Treasury maturities not collected: `5year`, `7year`
- Forex/crypto pairs outside the tracked symbol list

## Data caveats

- History depth follows table TTL and collection age; see the retention figure
  in `docs/plots/fig02_retention_coverage.svg`.
- Adjusted series are split-adjusted from Yahoo bars plus a forward dividend
  factor computed on read; they are an approximation, not exchange-official
  adjusted closes.
- `INSTITUTIONAL_HOLDINGS` matches 13F rows by issuer name through the symbol
  catalogue, not by a CUSIP-to-symbol map.
- Intraday FX "OHLC" bars are flat because the producer samples one rate per
  minute.
