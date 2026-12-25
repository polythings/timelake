# timelake-catalog

An [Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/) for [Timelake](https://timelake.dev) tables, for
engines that find tables through a catalog and not by a path. It is optional: Timelake reads and writes the same tables
without it, at the same time. So far it answers what a reader asks: the configuration, namespaces, and tables.

It keeps no state. Object storage holds everything, so any number of catalogs can serve one warehouse.

```bash
timelake-catalog --warehouse s3://bucket/warehouse        # http://127.0.0.1:8181, for programs on this machine
```

If other machines can reach the address (`--listen 0.0.0.0:8181`), clients need a token, which the catalog takes from
`TIMELAKE_CATALOG_TOKEN` or `--token-file`. `--allow-anonymous` leaves the check to something in front of it. The token is
for the whole warehouse, and is sent in the clear, so put TLS in front of the catalog. Clients get no credentials for the
bucket: they read data files with their own.

```python
from pyiceberg.catalog.rest import RestCatalog

RestCatalog("timelake", uri="http://127.0.0.1:8181").load_table("iot.readings").scan().to_arrow()
```

```sql
-- DuckDB. With a token: CREATE SECRET catalog (TYPE iceberg, TOKEN '…'), and SECRET catalog in place of the type 'none'.
ATTACH '' AS lake (TYPE iceberg, ENDPOINT 'http://127.0.0.1:8181', AUTHORIZATION_TYPE 'none');
SELECT count(*) FROM lake.iot.readings;
```

As a library:

```rust
use timelake::Lake;
use timelake_catalog::{Catalog, router};

let catalog = Catalog::new(Lake::open("s3://bucket/warehouse", Default::default())?);
let app = router(catalog); // an axum::Router, without the token check that `serve` adds
```

- Design: [spec 32](https://timelake.dev/spec/0032-rest-catalog)
- Source: [github.com/polythings/timelake](https://github.com/polythings/timelake)

Licensed under the Apache License 2.0.
