# Reads of a day while late files wait, and after they were merged

Milliseconds, medians of 9: the average, the maximum, and a count for each series; the average of all rows; and the averages of each hour.


## 1 times the series, late 20 %

- file 0.0 MB, 443 rows, commit 109
- file 0.1 MB, 17564 rows, commit 109
- file 0.1 MB, 13414 rows, commit 107
- file 3.0 MB, 1135510 rows, commit 105
- file 0.1 MB, 17385 rows, commit 107
- file 0.3 MB, 43706 rows, commit 88
- file 0.3 MB, 46306 rows, commit 60
- file 13.5 MB, 6075207 rows, commit 41

| files and cores | how copies are removed | each series | all rows | each hour |
|---|---|---:|---:|---:|
| waiting, cores 0 | parts | 623 | 509 | 599 |
| waiting, cores 0 | whole | 621 | 508 | 599 |
| waiting, cores 0 | keys-first | 709 | 559 | 645 |
| waiting, cores 0 | copies not removed | 169 | 47 | 129 |
| merged, cores 0 | parts | 161 | 39 | 124 |
| merged, cores 0 | whole | 161 | 39 | 123 |
| merged, cores 0 | keys-first | 161 | 39 | 124 |
| merged, cores 0 | copies not removed | 161 | 39 | 124 |
| waiting, cores 0,1 | parts | 411 | 344 | 398 |
| waiting, cores 0,1 | whole | 444 | 365 | 424 |
| waiting, cores 0,1 | keys-first | 435 | 332 | 393 |
| waiting, cores 0,1 | copies not removed | 115 | 31 | 88 |
| merged, cores 0,1 | parts | 84 | 21 | 65 |
| merged, cores 0,1 | whole | 83 | 21 | 65 |
| merged, cores 0,1 | keys-first | 84 | 21 | 65 |
| merged, cores 0,1 | copies not removed | 84 | 21 | 65 |
| waiting, cores 0-7 | parts | 223 | 193 | 213 |
| waiting, cores 0-7 | whole | 281 | 239 | 267 |
| waiting, cores 0-7 | keys-first | 212 | 185 | 202 |
| waiting, cores 0-7 | copies not removed | 32 | 10 | 25 |
| merged, cores 0-7 | parts | 32 | 9 | 26 |
| merged, cores 0-7 | whole | 31 | 11 | 26 |
| merged, cores 0-7 | keys-first | 32 | 12 | 26 |
| merged, cores 0-7 | copies not removed | 31 | 9 | 25 |

## 1 times the series, late 2 %

- file 0.0 MB, 47 rows, commit 109
- file 0.1 MB, 17423 rows, commit 109
- file 2.7 MB, 1259156 rows, commit 105
- file 0.0 MB, 47 rows, commit 107
- file 0.1 MB, 17444 rows, commit 107
- file 0.0 MB, 55 rows, commit 105
- file 0.1 MB, 10428 rows, commit 103
- file 12.0 MB, 6169528 rows, commit 41

| files and cores | how copies are removed | each series | all rows | each hour |
|---|---|---:|---:|---:|
| waiting, cores 0 | parts | 596 | 486 | 572 |
| waiting, cores 0 | whole | 595 | 485 | 572 |
| waiting, cores 0 | keys-first | 686 | 533 | 621 |
| waiting, cores 0 | copies not removed | 163 | 42 | 125 |
| merged, cores 0 | parts | 160 | 39 | 123 |
| merged, cores 0 | whole | 160 | 38 | 123 |
| merged, cores 0 | keys-first | 160 | 39 | 123 |
| merged, cores 0 | copies not removed | 160 | 38 | 123 |
| waiting, cores 0,1 | parts | 405 | 325 | 389 |
| waiting, cores 0,1 | whole | 431 | 346 | 401 |
| waiting, cores 0,1 | keys-first | 371 | 293 | 337 |
| waiting, cores 0,1 | copies not removed | 85 | 22 | 66 |
| merged, cores 0,1 | parts | 83 | 21 | 65 |
| merged, cores 0,1 | whole | 83 | 21 | 65 |
| merged, cores 0,1 | keys-first | 83 | 21 | 65 |
| merged, cores 0,1 | copies not removed | 83 | 21 | 65 |
| waiting, cores 0-7 | parts | 200 | 179 | 188 |
| waiting, cores 0-7 | whole | 245 | 220 | 232 |
| waiting, cores 0-7 | keys-first | 206 | 177 | 193 |
| waiting, cores 0-7 | copies not removed | 33 | 9 | 25 |
| merged, cores 0-7 | parts | 30 | 10 | 25 |
| merged, cores 0-7 | whole | 31 | 9 | 25 |
| merged, cores 0-7 | keys-first | 31 | 9 | 27 |
| merged, cores 0-7 | copies not removed | 31 | 9 | 25 |

## 7 times the series, late 20 %

- file 0.0 MB, 3101 rows, commit 108
- file 0.5 MB, 122948 rows, commit 108
- file 19.1 MB, 7948570 rows, commit 104
- file 0.0 MB, 3353 rows, commit 106
- file 0.5 MB, 121695 rows, commit 106
- file 0.0 MB, 3808 rows, commit 104
- file 0.0 MB, 4284 rows, commit 103
- file 0.0 MB, 4354 rows, commit 102
- file 0.3 MB, 51660 rows, commit 100
- file 0.4 MB, 79030 rows, commit 90
- file 0.5 MB, 104881 rows, commit 80
- file 0.6 MB, 130424 rows, commit 70
- file 0.8 MB, 159593 rows, commit 60
- file 1.0 MB, 183274 rows, commit 50
- file 96.8 MB, 42526449 rows, commit 40

| files and cores | how copies are removed | each series | all rows | each hour |
|---|---|---:|---:|---:|
| waiting, cores 0 | parts | 4701 | 3947 | 4563 |
| waiting, cores 0 | whole | 4706 | 3928 | 4525 |
| waiting, cores 0 | keys-first | 5488 | 4412 | 5030 |
| waiting, cores 0 | copies not removed | 1157 | 303 | 865 |
| merged, cores 0 | parts | 1100 | 250 | 838 |
| merged, cores 0 | whole | 1101 | 250 | 839 |
| merged, cores 0 | keys-first | 1102 | 250 | 839 |
| merged, cores 0 | copies not removed | 1102 | 250 | 840 |
| waiting, cores 0,1 | parts | 3579 | 3048 | 3383 |
| waiting, cores 0,1 | whole | 3491 | 3043 | 3369 |
| waiting, cores 0,1 | keys-first | 3059 | 2481 | 2812 |
| waiting, cores 0,1 | copies not removed | 617 | 160 | 468 |
| merged, cores 0,1 | parts | 562 | 129 | 431 |
| merged, cores 0,1 | whole | 562 | 129 | 431 |
| merged, cores 0,1 | keys-first | 562 | 128 | 432 |
| merged, cores 0,1 | copies not removed | 560 | 129 | 431 |
| waiting, cores 0-7 | parts | 2482 | 2120 | 2356 |
| waiting, cores 0-7 | whole | 2673 | 2243 | 2497 |
| waiting, cores 0-7 | keys-first | 1567 | 1408 | 1498 |
| waiting, cores 0-7 | copies not removed | 180 | 58 | 141 |
| merged, cores 0-7 | parts | 172 | 48 | 133 |
| merged, cores 0-7 | whole | 169 | 45 | 136 |
| merged, cores 0-7 | keys-first | 168 | 45 | 137 |
| merged, cores 0-7 | copies not removed | 168 | 43 | 134 |
