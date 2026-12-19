# Exchange Rate

The exchange rate information is downloaded from the Bank of France with the command `finance-toolkit update-rates`, see [below](#update-the-exchange-rate-table). Finance Toolkit performs cleanup for the data internally and the final results are stored in CSV in the following structure:

```
Date,USD,CNY
2024-01-05,1.0921,7.813
2024-01-04,1.0953,7.833
2024-01-03,1.0919,7.8057
2024-01-02,1.0956,7.8264
2024-01-01,,
2023-12-31,,
2023-12-30,,
2023-12-29,1.105,7.8509
2023-12-28,1.1114,7.8941
```

where:

* The "Date" column is the date of the exchange rates. Note that the accuracy stops at the date level, we don't have precision on finer levels (hours, minutes, seconds).
* Other columns represent the exchange rate between the base currency Euro and the target currency `$CODE`, for example, the U.S. Dollar (USD) and the Chinese Yuan (CNY).
* If the exchange rate is missing on some dates, we use the forward-filling technique, meaning that we take the latest valid value for the current date.

## Operations

### Convert Balances

Converting the balances of all foreign accounts from a foreign currency to the base concurrency (EUR) is done via the `finance-toolkit convert` command.

```
(venv) ➜  finance-toolkit git:(exchange-rate|u=) finance-toolkit convert
$$$ Summary $$$
---------------
2 files done (action: convert).
---------------
Sources:
- /finance-data/balance.sstark-BNP-LVA.USD.csv
- /finance-data/balance.astark-BNP-CHQ.USD.csv
Targets:
- /finance-data/balance.sstark-BNP-LVA.EUR.csv
- /finance-data/balance.astark-BNP-CHQ.EUR.csv
Finished.
```

You can also combine the "convert" and "merge" commands into a single command via the command `finance-toolkit convert-and-merge` (available since v1.4.0).

### Convert Transactions

This is not yet supported.

### Update the Exchange-Rate Table

Run the command `finance-toolkit update-rates`. It downloads the rates of the watched currencies from [Webstat](https://webstat.banque-france.fr/), the statistical portal of the Bank of France, and saves them to `${FINANCE_ROOT}/exchange-rate.csv`. No account or API key is needed.

```
$ finance-toolkit update-rates
$$$ Summary $$$
---------------
2 files done (action: download).
---------------
Sources:
- https://webstat.banque-france.fr/export/csv/fr/catalogue/exr/EXR.D.CNY.EUR.SP00.A
- https://webstat.banque-france.fr/export/csv/fr/catalogue/exr/EXR.D.USD.EUR.SP00.A
Targets:
- /finance-data/exchange-rate.csv
Finished.
Latest rates:
- 1 EUR = 1.0921 USD (2024-01-05)
- 1 EUR = 7.813 CNY (2024-01-05)
```

The whole table is replaced, since Webstat provides the full history. If the rates of any currency cannot be downloaded, the existing table is left unchanged.

Then, run `finance-toolkit convert-and-merge` to convert the balances with the new rates.

Alternatively, a file `Webstat_Export_{YYYYMMDD}.csv` downloaded manually, in the format having one column per currency, is still imported from the download directory by the command `finance-toolkit move`.

Note that the exchange rates are usually delayed for a few days: as of day D, the latest available rate is the value of the day before (D-1) for Tuesday, Wednesday, Thursday, Friday, and Saturday; and the latest available rate is the value of the last Friday for Sunday (D-2) and Monday (D-3). Finance Toolkit temporarily relies on the latest exchange rate as the value for day D. Then, it will be corrected during the next run once the exchange rate of day D is available.

### Watch a New Currency

Update the finance configuration `${FINANCE_DATA}/finance-tools.yml` under the `exchange-rate` section. Add a new currency code there.

## Reference

- <https://en.wikipedia.org/wiki/ISO_4217>
