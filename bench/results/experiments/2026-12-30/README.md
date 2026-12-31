# Experiments of 2026-12-30

- [Seven rollups of a table, refreshed while a writer appends](rollup-levels/README.md) (#746)
- [A rollup catches up in steps](refresh-in-steps/README.md) (#679, [decision 67](../../../../spec/decisions/0067-refreshes-in-steps.md))

## Is it the answer that takes 5 seconds, or the end of the process? (#708, #713)

The setup and the conclusions are in [record 77](../../../../spec/decisions/0077-open-reads-again.md). The files are in
[`runs/process-end`](runs/process-end).

- `times.txt`: the sha256 of both builds, and 20 runs of a sum and of an export with each. "Before" has no limit on open reads, "after" has 64. "Datagrams
  sent" and "connections opened" are the machine's counters, and "look-ups dropped" is the network driver's `linklocal_allowance_exceeded`. After that, 5 sums
  with each of two times after which the system asks the DNS server again, and three sums that were looked at a second after their answer. Those
  end later, since the debugger holds them up.
- `stacks.txt`: what the threads of one of these three wait for.
- `ends.py.txt`: the script. `tables.py.txt` makes the two tables, and needs DuckDB.
