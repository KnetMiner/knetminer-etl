"""
A SnakeMake workflow that tests tab mapping.
"""

from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType

import ketl.helpers as khelpers
import ketl.tabmap.helpers as tbhelpers
from ketl.core import ConstantTripleMapper, PGElementType, SparkDataFrameTypes
from ketl.io.core import pg_df_2_pg_jsonl, triples_2_pg_df
from ketl.spark.utils import df_check_path, df_path
from ketl.tabmap.core import (ColumnTripleMapper, ColumnValueMapper,
                              SparkDataFrameMapper, TabFileMapper)
from ketl.tabmap.sample_config import ENCODING_MAPPER, PROTEINS_MAPPER

KETL_DATA = os.environ [ "KETL_DATA" ]
KETL_IN = os.path.abspath ( workflow.basedir )
KETL_OUT = f"{KETL_DATA}/output"
KETL_TMP = f"{KETL_DATA}/tmp"

# TODO: factorise it in a config file, fixture or alike
spark_session = SparkSession.builder\
	.master ( "local[*]" )\
	.appName ( "test_tabmap_snake" )\
	.getOrCreate()		
"""
A single Spark app and session is used for all the rules of the workflow. This typically requires `--force-use-threads`,
to avoid that a single app is spanned over multiple Spark client processes (creates issues to Spark).

An alternative model is one Spark session per rule, see the ENSEMBL example at 
tests/resources/ensembl/workflow.snakefile
"""

rule all:
	input:
		f"{KETL_OUT}/nodes-pg.json",
		f"{KETL_OUT}/edges-pg.json"


rule node_triples_2_json_pg:
	input:
		df_check_path ( f"{KETL_TMP}/nodes-pg.parquet" )
	output:
		f"{KETL_OUT}/nodes-pg.json"
	run:
		pg_df_2_pg_jsonl ( input[0], spark_session, output[0] )


rule node_triples_2_pg_df:
	"""
	Builds a single PG DataFrame from multiple triples DataFrames.

	This shows how to do that by unioning DFs.
	"""
	input:
		df_check_path ( f"{KETL_TMP}/gene-triples.parquet" ), 
		df_check_path ( f"{KETL_TMP}/protein-triples.parquet" )
	output:
		df_check_path ( f"{KETL_TMP}/nodes-pg.parquet" )
	run:
		triples_df = None
		for path in input:
			path = df_path ( path )
			triples_df = \
				spark_session.read.parquet ( path ) if not triples_df \
				else triples_df.unionByName ( spark_session.read.parquet ( path ) )

		pg_df = triples_2_pg_df ( triples_df, spark = spark_session, out_path = output[0] )


rule encodings_triples_2_json_pg:
	"""
	Builds the PG edges and saves them straight to JSON.

	Here, we have only one triples DF for edges, so we can show the alternative step that merges 
	the PG dataframe definition and the JSON dump in one rule. The former is lazy, so the performance 
	doesn't differ much.
	
	Presumably, we'll end up having at least one PG builder/exporter per element type (NODE, EDGE), 
	no matter the option you choose about the PG DF build and JSON dump steps.
	"""

	input:
		df_check_path ( f"{KETL_TMP}/encodings-triples.parquet" )
	output:
		f"{KETL_OUT}/edges-pg.json"
	run:
		triples_df = spark_session.read.parquet ( df_path ( input[0] ) )
		pg_df = triples_2_pg_df ( triples_df, spark = spark_session )
		pg_df_2_pg_jsonl ( pg_df, spark_session, output[0] )


rule map_gene_tsv:
	input:
		f"{KETL_IN}/test-genes.tsv"
	output:
		df_check_path ( f"{KETL_TMP}/gene-triples.parquet" )
	run:
		"""
		This is the ugly version. Typically, you'll want to isolate this into 
		a separate .py, which would receive tsv/parquet as params.
		
		"""
		tb_mapper = TabFileMapper (
			id_mapper = ColumnValueMapper ( column_id = "accession" ),	
			mapper_components = [
				ColumnTripleMapper ( column_id = "name", property = "hasGeneName" ),
				ColumnTripleMapper ( "accession", "hasAccession" ),
				ColumnTripleMapper ( "chromosome", "hasChromosomeId" ),
				ColumnTripleMapper ( "begin", "hasChromosomeBegin" ),
				ColumnTripleMapper ( "end", "hasChromosomeEnd" ),
				khelpers.type_triple_mapper ( "Gene" ),
				ConstantTripleMapper ( property = "source", constant_value = "SnakeTest" )
			],
			spark_options = { "inferSchema": False }
		)
		# This is reported to illustrate the feature, you shouldn't need it very often.
		tb_mapper.tab_file_loader.spark_data_frame_types = SparkDataFrameTypes (
			column_specs = {
				"begin": SparkDataFrameTypes.ColumnSpec ( IntegerType () ),
				"end": SparkDataFrameTypes.ColumnSpec ( IntegerType () )
			}
		)

		tb_mapper.map ( spark_session, input[0], out_path = output[0] )


rule map_protein_tsv:
	input:
		f"{KETL_IN}/test-proteins.tsv"
	output:
		df_check_path ( f"{KETL_TMP}/protein-triples.parquet" )
	run:
		"""
		This imports from a file of mappers/config.
		"""
		PROTEINS_MAPPER.map ( spark_session, input[0], out_path = output[0] )


rule map_encoding_tsv:
	input:
		# The 1-1 links to the genes are included in the proteins file, and our framework
		# allows for mapping the same files to multiple mappers.
		f"{KETL_IN}/test-proteins.tsv"
	output:
		df_check_path ( f"{KETL_TMP}/encodings-triples.parquet" )
	run:
		# methods like this convert from check path back to base path automatically
		ENCODING_MAPPER.map ( spark_session, input[0], out_path = output[0] )
