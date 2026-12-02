# Oxhaven

A Rust implementation of the Deephaven Community Core server. It aims to speak the same gRPC,
Arrow Flight and Barrage protocols as the Java server, so existing clients and the web IDE connect
unchanged, with the engine reimplemented in Rust.

Status: early. Not ready for data anyone depends on.

## What works

- The web IDE: the Python console, ticking tables in the grid, notebooks, the Log panel and
  Command History.
- From Python: table creation and operations (`update`, `where`, `sort`, joins, aggregations,
  `update_by`), Python functions in formulas, CSV and Parquet, pandas and numpy.
- Plots ([FIGURES](docs/FIGURES.md)), partitioned tables ([PARTITIONED](docs/PARTITIONED.md)),
  rollups and trees ([HIERARCHICAL](docs/HIERARCHICAL.md)), Kafka ([KAFKA](docs/KAFKA.md)),
  business calendars, and tables from other servers via `deephaven.uri` and `deephaven.barrage`.
- HTTPS ([TLS](docs/TLS.md)).

Not supported: Groovy, SQL, Iceberg, S3, JDBC, and most Java calls through `jpy`. Anything not
ported fails with an error naming the Java method. Known differences from Deephaven are listed
in [PARITY.md](PARITY.md).

## Contributing

Start with [AGENTS.md](AGENTS.md).

## License

[Apache 2.0](LICENSE). The Python package is named `deephaven` so existing scripts run
unchanged; whether that name can be used is still an open question before any release.
