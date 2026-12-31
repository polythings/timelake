# Seven rollups of a table, refreshed while a writer appends (#746)

**The question:** what does it save if the wider rollups of a run come from the narrower ones although rows come in
between them?

**Method:** made-up fans. One partition of a day has 36 million rows in one file (95 MB): 5,000 series, a row every 10
seconds for 20 hours. It has rollups of 1, 5, and 15 minutes, 1 and 6 hours, 1 day, and 7 days. A process appends a row
of each series every second. Another one runs `maintain`, for the rollups only, five times with 20 seconds in between.
"Before" is commit dc3942e7b, and "after" is the same with the change. Each has its own build, and they take turns, three
rounds each, in one job on a c8gd.2xlarge in the bucket's region, on S3.

**Medians of the three rounds,** in brackets the lowest and the highest:

| | Before | After |
|---|--:|--:|
| First refresh while the writer runs, s | 1.87 (1.60 to 1.97) | 1.35 (1.30 to 1.53) |
| Its GET requests | 172 (170 to 174) | 153 (153 to 153) |
| MB that it reads | 98.0 | 97.6 |
| The refreshes after it, 12 each, s | 0.96 (0.90 to 1.05) | 0.98 (0.92 to 1.13) |
| Peak memory of the process, MB | 1,696 (1,685 to 1,855) | 1,623 (1,610 to 1,655) |

- **Only the first refresh gains.** It reads the file of the whole day. The later ones read less than 2 MB, and take the
  same either way.
- **The bytes stay the same.** Before, the wider rollups went to the raw rows again. Probably the process still had
  them in its cache, so that shows as time and requests; this wasn't looked into.
- The difference in memory is too small, next to that between the rounds, to call it a gain.
- With no writer, both do the same: 1.48 s before, 1.36 s after, 150 requests each.
- All rollups of a round had the same counts and highest values at the end.

`runs.jsonl` has a line for each refresh, and `levels.py.txt` is the script (one round of one build).
