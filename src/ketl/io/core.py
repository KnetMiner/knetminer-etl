import glob
import json
import logging
import shutil
from typing import TextIO

from brandizpyes.io import dump_output
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import Row
from pyspark import RDD

from ketl.core import (GraphProperty, JSONBasedValueConverter, PGElementType,
                       ValueConverter)
from ketl.spark.utils import df_load, df_save

log = logging.getLogger ( __name__ )


def triples_2_pg_df (
	triples_df_or_path: DataFrame | str,
	spark: SparkSession | None = None,
	out_path: str | None = None
) -> DataFrame:
	"""
	Converts a DataFrame of triples (ie, with the columns 'id', 'key') into a DataFrame reflecting the PG-Format.

	## Parameters:

	:param triples_df_or_path: The input DataFrame with the triples, or the path to a (Parquet) file where to
	load it from. When a path is given, `spark` must be provided too. 

	:param spark: when `triples_df_or_path` is a path, the Spark session used to load the Parquet file 
	(mandatory param in that case).

	:param out_path: optional path where to save the resulting DataFrame as a Parquet file, using
	the checkpointing functions in `ketl.spark.utils`.

	## Returns:
	A data frame reflecting the structure of PG-Format, ie, with the columns:

	- `type` (string): either `PGElementType.NODE` or `PGElementType.EDGE`, populated based on the presence of :py:attr:`ketl.GraphProperty.FROM_KEY` 
		in the input triples. TODO: as said in other comments, we still need to validate both from/to are present.
	- `id` (string): from `triples_df.id`
	- `labels` (string array): an array, populated with the merge from triples_df.key == :py:attr:`ketl.GraphProperty.TYPE_KEY` values
	- `from` (string), `to` (string): present when triples_type is `PGElementType.EDGE`, and values taken from 
		`triples_df.key` == :attr:`ketl.GraphProperty.FROM_KEY`|:attr:`ketl.GraphProperty.TO_KEY`. 
		An error is raised if these are missing or there are multiple values for any set of triples 
		sharing an 'id'.
	- `properties` (dictionary): a dictionary with all the other properties, with the map values being all lists of unique values
		(internally collected as sets), and all values still being string representations/serializations of
		the actual values. These are unserialised by :func:`ketl.pg_df_2_pgjsonl`.
	"""

	# Let the show begin
	triples_df = df_load ( triples_df_or_path, spark )

	log.info ( f"Converting triples to PG-Format DataFrame" )

	# The DF that collects the node labels/types
	type_df = triples_df.filter ( F.col ( "key" ) == GraphProperty.TYPE_KEY )
	type_labels_df = type_df.groupBy ( "id" ).agg ( F.collect_set ( "value" ).alias ( "labels" ) )

	# The DFs about 'from' and 'to'. This are always created, later the element 'type' is 
	# established based on their presence.
	from_df = triples_df.filter ( F.col ( "key" ) == GraphProperty.FROM_KEY )
	to_df = triples_df.filter ( F.col ( "key" ) == GraphProperty.TO_KEY )
	from_values_df = from_df.groupBy ( "id" ).agg ( F.first ( "value" ).alias ( "from" ) )
	to_values_df = to_df.groupBy ( "id" ).agg ( F.first ( "value" ).alias ( "to" ) )

	# The property DF in 3 steps:
	# 

	# 1 Filter property rows
	properties_rows = triples_df.filter (
		~F.col ( "key" ).isin ( GraphProperty.TYPE_KEY, GraphProperty.FROM_KEY, GraphProperty.TO_KEY )
	)

	# 2. Agggregate them per node/edge and per property key
	property_values = properties_rows.groupBy ( "id", "key" ).agg (
		F.collect_set ( "value" ).alias ( "values" )
	)

	# 3. Build a map per node/edge with key/values pairs
	properties = property_values.groupBy ( "id" ).agg (
		F.map_from_entries (
			F.collect_list ( F.struct ( F.col ( "key" ), F.col ( "values" ) ) )
		).alias ( "properties" )
	)


	# Build the result DataFrame. 
	# Start from IDs, then join the other elements built above
	#

	result_df = triples_df.select ( "id" ).distinct()

	# Labels
	result_df = result_df.join ( type_labels_df, on = "id", how = "left" )

	# Edge endpoints - always join (will be null for nodes)
	result_df = result_df.join ( from_values_df, on = "id", how = "left" )
	result_df = result_df.join ( to_values_df, on = "id", how = "left" )

	# Properties (defaults to {})
	result_df = result_df.join ( properties, on = "id", how = "left" )
	result_df = result_df.withColumn (
		"properties",
		F.when ( F.col ( "properties" ).isNull(), F.create_map() ).otherwise ( F.col( "properties" ) )
	)

	# node/edge identifier - auto-detect based on presence of FROM_KEY
	result_df = result_df.withColumn (
		"type",
		F.when ( F.col ( "from" ).isNotNull(), F.lit ( PGElementType.EDGE.value ) )
		 .otherwise ( F.lit ( PGElementType.NODE.value ) )
	)

	# TODO, validations (as separate function):
	# - id
	# - #labels > 0 and = 1 for edges (concern of neoloader)
	# - from/to present if EDGE, and not null

	log.info ( f"PG-Format DataFrame created, returning it for use" )

	# Save if requested
	if out_path:
		df_save ( result_df, out_path )

	# Eventually!
	return result_df


def pg_df_2_pg_jsonl (
	pg_df_or_path: DataFrame | str,
	spark: SparkSession | None = None,
	out_path: str | TextIO | None = None,
	value_converters: dict[str, ValueConverter] | None = None
) -> str | None:
	"""
	Writes a DataFrame in the JSONL/PG format to a file if `out_path` is provided.

	## Parameters:
	- `pg_df_or_path`: when a :class:`DataFrame`, the input DF in PG-Format (see :func:`triples_2_pg_df`).
		When a string, the path to a Parquet file storing the same kind of data frame, which is loaded
		through `spark`.

	- `spark`: when `pg_df_or_path` is a path, the Spark session used to load the Parquet file. So, it 
		is mandatory in that case.

	- `out_path`: has the same semantics of the corresponding parameter passed to :func:`dump_output`, that is:
		writes to a file path, or a file-like object, or to a to-be-returned string buffer. **Note**: internally, if
		this is a path string, it uses :meth:`RDD.saveAsTextFile`, for efficiency reasons.

	- `value_converters`: A dictionary of value converters, to be used
		to unserialise from string representations in the property values back to the real values. If a converter
		isn't set for a property key, we use the default :class:`JSONBasedValueConverter` (see its docstring for
		details).

	## Returns:
		The JSONL/PG content as a string if `out_path` is None, otherwise None.

	"""

	default_converter = JSONBasedValueConverter ()

	def pg_row_2_json ( row: Row ) -> str:
		"""
		Serialises a row from a PG format dataframe into JSON (in PG-JSONL format).
		"""
		# Unserialise the property values, which yield JSON representations
		properties = {}
		for k, vlist in row.properties.items():
			converter = value_converters.get ( k, default_converter )
			properties [ k ] = [ converter.unserialize ( v ) for v in vlist ]

		# The PG-JSON element
		pg_elem = {
			"type": row.type,
			"id": row.id,
			"labels": row.labels,
			"properties": properties
		}
		if row.type == PGElementType.EDGE.value:
			pg_elem [ "from" ] = row [ "from" ]
			pg_elem [ "to" ] = row [ "to" ]
			
		# No trailing newline, since saveAsTextFile() adds it. writer() adds it explicitly.
		return json.dumps ( pg_elem )


	def writer ( fh: TextIO ):
		"""
		The writer for :func:`ketl.dump_output`.

		Just iterates over the DataFrame rows and dumps PG-Format JSON objects.
		"""

		# pg_df_or_path is now a DF
		for row in pg_df_or_path.toLocalIterator ():
			fh.write ( pg_row_2_json ( row ) + "\n" )

	pg_df_or_path = df_load ( pg_df_or_path, spark )

	if not value_converters: value_converters = {}
	
	if not isinstance ( out_path, str ):
		# If you don't have a file path in a string, you're likely testing and you want an output string
		# or alike.
		return dump_output ( writer, out_path )

	# If it's a file, we dump the data using the Spark helpers for that, which are more
	# efficient
	log.info ( f"Saving PG dataframe to \"{out_path}\"" )
	out_tmp_dir = out_path + ".tmpdir" # Spark creates fragments in a directory, so we need this intermediate
	log.debug ( f"Saving to temp dir \"{out_tmp_dir}\" first " )
	# saveAsTextFile() fails if the directory exists, eg, left there by a failed run
	shutil.rmtree ( out_tmp_dir, ignore_errors = True )
	(
		pg_df_or_path
	  .rdd
		.map ( pg_row_2_json )
		.saveAsTextFile ( out_tmp_dir )
	)
	log.debug ( f"Building the final output file from fragments" )

	# Spark writes one part-NNNNN file per partition, plus markers like _SUCCESS, which we skip.
	# JSONL is line-based, so concatenating the fragments yields a valid JSONL file.
	# File parts could be read in arbitrary, and that's fine too, since PG element order is always
	# irrelevant
	part_paths = glob.glob ( f"{out_tmp_dir}/part-*" )
	with open ( out_path, "wb" ) as out_fh:
		for part_path in part_paths:
			with open ( part_path, "rb" ) as part_fh:
				shutil.copyfileobj ( part_fh, out_fh, length = 16 * 1024 ** 2 )

	shutil.rmtree ( out_tmp_dir )
	log.info ( f"PG data saved" )

