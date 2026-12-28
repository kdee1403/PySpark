# Db2 Migration Options

Efficiency ranking and PySpark involvement | Prepared December 26, 2026

**Scope:** One-time, large-table migration from mainframe Db2 for z/OS to
Amazon RDS for Db2 (LUW). Intended example: Db2 12 for z/OS -> RDS Db2 LUW
11.5.9; this combination remains live-untested in the current programs.

## Comparison

| Rank | Migration option | Expected efficiency | PySpark involvement |
| --- | --- | --- | --- |
| 1 | Native UNLOAD -> S3 -> RDS native LOAD | Typically strongest for large-volume transfers; S3-to-RDS loading avoids client-network bottlenecks. | Optional: transformation or file preparation. |
| 2 | Native UNLOAD -> Db2 LOAD CLIENT | Fast native loading, but client-to-RDS bandwidth can limit throughput. | Not required: Python can orchestrate the utility. |
| 3 | AWS DMS full load | Efficient managed workflow with less custom code; throughput depends on DMS sizing and endpoint limitations. | Not required. |
| 4 | Native UNLOAD -> PySpark -> JDBC inserts | Efficient source extraction, but JDBC insertion generally limits target throughput. | Used to read/transform files and write JDBC batches. |
| 5 | JDBC extraction -> Parquet -> JDBC inserts | Convenient, but both extraction and loading depend on JDBC throughput. | Used for extraction, Parquet staging, and loading. |
| 6 | Native UNLOAD -> Db2 IMPORT | Generally slower than native LOAD because it uses logged INSERT processing. | Not required. |
| Varies | Enterprise ETL/replication tools | Depends on whether the tool uses bulk loading, JDBC inserts, or replication. | Usually not required; product-dependent. |

## Important qualifications

- This is a practical ranking for a one-time migration of large tables from
  Db2 for z/OS to RDS Db2, based on expected bulk-loading efficiency. It is
  **not a measured benchmark or a guaranteed performance order**.
- Ranks 2 and 3 can swap depending on network bandwidth, table size, and DMS
  configuration. Native UNLOAD scheduling, file transfer, and conversion also
  contribute to end-to-end elapsed time.
- DMS's native Db2 for z/OS source supports **full load, not change data
  capture (CDC)**. Enterprise CDC options require separate vendor support
  and licensing checks.
- The current PySpark JDBC loader uses one write partition, favoring limited
  connection pressure over maximum throughput.
- PySpark can support transformations before S3-staged native LOAD, but its
  output must be a **LOAD-compatible format, not Parquet directly**.
- Prepare a compatible Db2 LUW target schema and verify encoding, record
  handling, permissions, TLS, recovery implications, and content reconciliation.

## Recommendation

Prioritize **S3 + native LOAD for bulk throughput**, **DMS for operational
simplicity**, and **PySpark when transformations are central**. Benchmark
representative tables before selecting the production approach.

## References

- [AWS: Loading Db2 data through Amazon S3](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/db2-migration-load-from-s3.html)
- [AWS DMS: Db2 for z/OS source limitations](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Source.DB2zOS.html)
- [AWS DMS: RDS Db2 and Db2 LUW target support](https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Target.DB2.html)
- [AWS: Db2 LOAD CLIENT guidance](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/db2-native-db2-tools-load.html)
