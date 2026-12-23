# Changelog

*This file was updated on 2026-12-22. Please keep this note up to date.*

## 1.0.0 (unreleased)
* Grand renaming of component mappers (eg, `ValueMapper`, `RowTripleMapper`) into rules (to avoid confusion with data source mappers like `SparkDataFrameMapper`).
* `GraphProperty` merged into `GraphTriple`, due to the former being not very useful.
* Similarly, `PropertyRuleMixin` was renamed to `TripleRuleMixin`.


## 1.0.0.dev2 (2026-12-22)
* PG-JSONL Neo4j loader added.
* Some documentation added.
* Module names and arrangement changed in a namespace-oriented way.
* [Grand restructuring][R1.0.0:10] to make mapping and workflow definitions simpler

[R1.0.0:10]: https://github.com/KnetMiner/knetminer-etl/issues/2


## 1.0.0.dev1 (2026-03-03)
* First pre-release.
* Tabular mappers.
* Spark Utils.
* Poetry project.
* CI scrips based on our [knetminer-common][R1.0.0.dev1:10].

[R1.0.0.dev1:10]: https://github.com/Rothamsted/knetminer-common/tree/ci-build-v2/ci-build-v2
