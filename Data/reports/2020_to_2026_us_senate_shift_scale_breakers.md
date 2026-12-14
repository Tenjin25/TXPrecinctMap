# 2020→2026 U.S. Senate shift-scale breakers

These are the Texas counties where the 2026 U.S. Senate R−D margin moved **25.00 points or more** from the 2020 U.S. Senate margin. This is the ceiling of the atlas shift legend’s “Extreme — 25+ pts” bucket. Election margins use candidate surnames: Hegar/Cornyn in 2020 and Talarico/Paxton in 2026. Shifts use partisan notation, so `D+26.00` means a 26-point move toward the Democratic candidate. Other-party votes remain in each margin’s denominator. Each margin is the difference between the Republican and Democratic vote shares rounded to two decimals; the shift is the difference between those displayed margins.

The 2026 county figures use the Texas Secretary of State election results feed, last updated December 8, 2026. The project records an official canvass report as available and validates the U.S. Senate county totals against the statewide summary.

This report covers counties. The repository has earlier-year district allocations but no 2026 U.S. Senate district allocations, so district shifts are not included.

## Summary

| Geography | Areas beyond the shift scale | Toward Democrats | Toward Republicans |
|---|---:|---:|---:|
| Counties | 26 | 26 | 0 |

## Population and turnout context

The 26 qualifying counties had **3,361,113 residents** in the 2025 Census estimates, **10.60% of Texas’s population**. They cast **953,882 votes** in the 2026 U.S. Senate race, **9.61% of the statewide total**. Statewide, the R−D margin moved from Cornyn +9.64 in the 2020 U.S. Senate race to Talarico +12.14 in 2026, a D+21.78 shift. These totals show the size of the electorate in the counties that crossed the 25-point threshold; they do not isolate the cause of the shift.

Largest qualifying counties by 2025 population:

| County | 2025 residents | 2026 Senate votes | Shift |
|---|---:|---:|---:|
| Hidalgo | 921,549 | 203,234 | D+30.86 |
| Brazoria | 419,080 | 142,168 | D+26.25 |
| Hays | 304,390 | 120,185 | D+26.41 |
| Brazos | 249,088 | 80,226 | D+26.49 |
| Ellis | 240,867 | 88,840 | D+32.38 |
| Johnson | 218,048 | 70,209 | D+27.40 |

## Counties

| Area | 2020 margin | 2026 margin | Shift |
|---|---:|---:|---:|
| Andrews | Cornyn +70.95 | Paxton +43.55 | D+27.40 |
| Bastrop | Cornyn +14.79 | Talarico +10.92 | D+25.71 |
| Brazoria | Cornyn +20.83 | Talarico +5.42 | D+26.25 |
| Brazos | Cornyn +20.49 | Talarico +6.00 | D+26.49 |
| Caldwell | Cornyn +10.72 | Talarico +15.67 | D+26.39 |
| Crane | Cornyn +66.53 | Paxton +40.14 | D+26.39 |
| Crockett | Cornyn +55.73 | Paxton +29.17 | D+26.56 |
| Deaf Smith | Cornyn +46.81 | Paxton +15.03 | D+31.78 |
| Ector | Cornyn +48.26 | Paxton +18.89 | D+29.37 |
| Ellis | Cornyn +36.80 | Paxton +4.42 | D+32.38 |
| Hays | Hegar +5.58 | Talarico +31.99 | D+26.41 |
| Hidalgo | Hegar +15.60 | Talarico +46.46 | D+30.86 |
| Johnson | Cornyn +54.48 | Paxton +27.08 | D+27.40 |
| Kaufman | Cornyn +35.67 | Talarico +1.28 | D+36.95 |
| Liberty | Cornyn +58.88 | Paxton +28.07 | D+30.81 |
| Maverick | Hegar +15.73 | Talarico +41.03 | D+25.30 |
| Moore | Cornyn +60.86 | Paxton +30.67 | D+30.19 |
| Ochiltree | Cornyn +80.65 | Paxton +53.55 | D+27.10 |
| Pecos | Cornyn +37.31 | Paxton +9.14 | D+28.17 |
| Reagan | Cornyn +69.13 | Paxton +38.21 | D+30.92 |
| Reeves | Cornyn +18.80 | Talarico +7.73 | D+26.53 |
| Starr | Hegar +15.71 | Talarico +55.75 | D+40.04 |
| Waller | Cornyn +28.91 | Paxton +1.25 | D+27.66 |
| Winkler | Cornyn +65.64 | Paxton +39.26 | D+26.38 |
| Yoakum | Cornyn +67.95 | Paxton +37.68 | D+30.27 |
| Zapata | Hegar +10.86 | Talarico +40.78 | D+29.92 |

## Source

Generated from [`Data/contests/us_senate_2020.json`](../contests/us_senate_2020.json), [`Data/contests/us_senate_2026.json`](../contests/us_senate_2026.json), the [2025 Census county population estimates](../tx_county_population_estimates_2025.csv), and the [2026 source metadata](../contests/source_2026.json). The 2026 results originate from the [Texas Secretary of State election results page](https://goelect.txelections.civixapps.com/ivis-enr-ui/races).
