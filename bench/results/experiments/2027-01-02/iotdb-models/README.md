# IoTDB's table model and its tree model with the same rows

The question and the decision are in [decision 85](../../../../../spec/decisions/0085-iotdb-table-model.md).

**Method:** `models.py.txt` loads the industrial workload at the scale `tiny` (500 tags, 2 days, 12,550,030 rows, in 312 batches)
three times into IoTDB 2.0.12, and then sends five reads to both models, 20 times each in turns of one kind. Every insert
request has about 10,000 rows. The client is one Python process that sends the official client's requests.

- `table, rows by time`: the table model, with the rows of a request in the order of their times.
- `table`: the table model, with the rows of a device beside each other. The reads are of this table.
- `tree`: the tree model, an aligned device for each tag, a tablet for each device, many tablets in a request.

**`runs.jsonl`:** first a line for each load, with the seconds, the CPU seconds of the client, and the size of the files after
`FLUSH` (as the server says it). Then a line for each read in each model: the first time and the median of 20, in
milliseconds, until the whole answer is in the client's memory. One run, on 8 of the 32 cores of a shared machine where other jobs ran, so
differences of a third mean little.

**To repeat it,** on Linux: `IOTDB_MEMORY=8G bench/infra/servers.sh up iotdb`, a copy of `models.py.txt` as `models.py`, and
`uv run python models.py runs.jsonl`.

`small_reads.py.txt` sends the reads of `timebench reads` to the tree model, to compare them with those that the table model
and the other systems answer. Its first lines say how to run it.
