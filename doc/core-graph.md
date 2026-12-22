# Graph Triple Representation in KnetMiner ETL

TODO, outline:

## Graph Triples
* A graph is made of `GraphTriple` instances. Inspired by RDF, a triple is a node or edge ID and an attached named property...
* KETL mappers convert various sources to triples
 

## Mappers
* A major function in KETL is mapping data sources to triples. This is achieved through data source mappers (`DataSourceMapperBase` and its descendants, eg, `SparkDataFrameMapper`, `TabFileMapper`), which map a whole data source.
* Data source mappers are built with mapping rules (`ValueRuleABC` and its descendants, eg, `ColumnTripleRule`, `ConstantTripleRule`), which map single units of data, eg, a column value in a row, to values or triples. At the moment, 