import logging
import uuid

import pytest
from assertpy import assert_that
from pyspark.sql import SparkSession

from ketl.spark.utils import (create_spark_session_from_config, df_check_path,
                              df_load, df_path, df_rough_size, df_save,
                              df_union_all_by_name)

log = logging.getLogger ( __name__ )


@pytest.mark.integration
def test_saving_n_loading_df ( spark_session: SparkSession ):
	test_data = [ (1, "Alice"), (2, "Bob"), (3, "Cathy") ]
	test_headers = [ "id", "name" ]
	test_df = spark_session.createDataFrame ( test_data, test_headers )

	# Save
	ckpt_path = f"/tmp/ketl_spark_utils_checkpoint_{uuid.uuid4().hex[:8]}.parquet"
	df_save ( test_df, ckpt_path )


	# Let's test this function here, it's so small, not worth a dedicated test
	assert_that ( 
		df_check_path ( ckpt_path ),
		"The checkpoint file exists" 
	).exists ()
	
	loaded_df = df_load ( ckpt_path, spark_session )

	# And now check

	assert_that ( loaded_df.columns, "Reloaded DF has the same schema" )\
		.is_equal_to ( test_headers )
	
	loaded_tuples = set( tuple(row) for row in loaded_df.collect() )
	test_tuples = set( tuple(row) for row in test_data )

	assert_that ( loaded_tuples, "Reloaded DF has the same data" )\
		.is_equal_to ( test_tuples )
	
	# Saved .parquet has 1 partition only. This is internal, it's transparent to the client.
	assert_that ( loaded_df.rdd.getNumPartitions (), "Reloaded DF has 1 partition" )\
		.is_equal_to ( 1 )

# /test_saving_n_loading


@pytest.mark.parametrize (
	ids = [ "basic", "not check path", "empty", "none" ],
	argnames = "test_path, expected_path",
	argvalues = [
		( "/tmp/some_intermediate.parquet/_SUCCESS", "/tmp/some_intermediate.parquet" ),
		( "/tmp/some_intermediate.parquet", "/tmp/some_intermediate.parquet" ),
		( "", "" ),
		( None, None )
	]
)
def test_df_path ( test_path, expected_path ):
	"""
	Tests :meth:`DataFrameCheckpointManager.df_path`
	"""
	
	resolved_path = df_path ( test_path )

	assert_that ( resolved_path, "Resolved path is correct" )\
		.is_equal_to ( expected_path )


@pytest.mark.integration
def test_check_path_auto_conversion ( spark_session: SparkSession ):
	"""
	Tests that :fun:`df_check_path` and
	:fun:`df_load` work correctly when they're given a check path
	as input/output path.
	"""
	
	test_data = [ (1, "Alice"), (2, "Bob"), (3, "Cathy") ]
	test_headers = [ "id", "name" ]
	test_df = spark_session.createDataFrame ( test_data, test_headers )
	
	# Save
	out_path = f"/tmp/ketl_spark_utils_checkpoint_{uuid.uuid4().hex[:8]}.parquet"
	check_path = df_check_path ( out_path )
	df_save ( test_df, check_path )

	# The out_path must exist
	assert_that ( out_path, "Output path exists" ).exists ()

	# So, let's try the loading
	loaded_df = df_load ( check_path, spark_session )

	# If there is no error, it went fine. Let's check the DF just in case
	assert_that ( loaded_df.count (), "Reloaded DF has the right cardinality" )\
		.is_equal_to ( test_df.count () )
	

@pytest.mark.skip ( reason = "TODO: df_save() repartitioning requires review" )
@pytest.mark.integration
@pytest.mark.parametrize (
	ids = [ "reduce", "increase" ],
	argnames = "n_original_partitions, n_induced_partitions",
	argvalues = [ (10, 2), (1, 5) ]
)
def test_checkpoint_manager_repartition ( 
	n_original_partitions: int, n_induced_partitions: int, spark_session: SparkSession
):
	"""
	Tests that internally, :fun:`df_save` repartitions 
	a DF, either by reducing the partitions or increasing them, depending on the original
	DF size.

	## Parameters:
	:param n_original_partitions: number of partitions to create the original DF with

	:param n_induced_partitions: number of partitions to induce when 
		:fun:`df_save` computes the no of partitions for
		the saved DF (see the test implementation for details)
	"""	
	# Create a DF with many partitions
	test_data = [ (i, f"Name_{i}") for i in range (1000) ]
	test_headers = [ "id", "name" ]
	test_df = spark_session.createDataFrame ( test_data, test_headers )\
		.repartition ( n_original_partitions )

	# Save
	ckpt_path = f"/tmp/ketl_spark_utils_checkpoint_{uuid.uuid4().hex[:8]}.parquet"

	# Induce n_induced_partitions partitions, by using the estimated size and setting an adequate target_partition_size
	size = df_rough_size ( test_df )

	# It's worth this sanity test
	assert_that ( size, "Estimated DF size is consistent" )\
		.is_positive ()

	target_partition_size = size // n_induced_partitions
	saved_df = df_save ( test_df, ckpt_path, target_partition_size = target_partition_size )

	n_partitions = saved_df.rdd.getNumPartitions ()
	log.info ( 
		"test_checkpoint_manager_repartition(), saved partitions: " +
		f"{n_partitions} (planned {n_induced_partitions}, original {n_original_partitions})"
	)

	# Should have repartitioned to n_induced_partitions
	# This is the only thing we can test here, since the computed partitions depend on the estimated
	# DF size, which in turn, depends on a random sample, which, of course, varies randomly.
	#
	is_consistent = \
		n_original_partitions > n_induced_partitions and n_partitions < n_original_partitions \
		or n_partitions > n_original_partitions
	assert_that ( is_consistent, f"Reloaded DF has the no of expected partitions" ) \
		.is_true ()
		
	
	loaded_df = df_load ( ckpt_path, spark_session )

	loaded_tuples = set( tuple ( row ) for row in loaded_df.collect () )
	test_tuples = set( tuple ( row ) for row in test_data )

	assert_that ( loaded_df.columns, "Reloaded DF has the same schema" )\
		.is_equal_to ( test_headers )
	assert_that ( loaded_tuples, "Reloaded DF has the same data" )\
		.is_equal_to ( test_tuples )
	
# /test_checkpoint_manager_repartition


def test_create_spark_session_from_config_basic ():
	"""
	Test the creation of a Spark session from a config dictionary.
	"""

	config = {
		"master": "local[*]",
		"appName": "test_spark_session_from_config",
		"getOrCreate": True,
		"config": {
			"inferSchema": False
		}
	}

	spark_session = create_spark_session_from_config ( config )
	assert_that ( spark_session, "Spark session is created" ).is_not_none ()
	assert_that ( spark_session.sparkContext.master, "Spark session has the right master" )\
		.is_equal_to ( config["master"] )
	# Actually, getOrCreate will reuse the session fixture
	assert_that ( spark_session.sparkContext.appName, "Spark session has the right app name" )\
		.is_equal_to ( "test_ketl" )
	

def test_create_spark_session_from_config_defaults ():
	spark_session = create_spark_session_from_config ()
	assert_that ( spark_session, "Spark session is created" ).is_not_none ()
	assert_that ( spark_session.sparkContext.master, "Spark session has the default master" )\
		.is_equal_to ( "local[*]" )
	# Same as above
	assert_that ( spark_session.sparkContext.appName, "Spark session has the default app name" )\
		.is_equal_to ( "test_ketl" )
	

def test_df_union_all_by_name ( spark_session: SparkSession ):
	"""
	Tests :fun:`df_union_all_by_name` with a few DFs, with the same and different schemas, and with
	both DF and path inputs.
	"""
	df1 = spark_session.createDataFrame ( [ (1, "Alice"), (2, "Bob") ], [ "id", "name" ] )
	df2 = spark_session.createDataFrame ( [ (3, "Cathy"), (4, "David") ], [ "id", "name" ] )
	df3 = spark_session.createDataFrame ( [ (5, "Eve"), (6, "Frank") ], [ "id", "name" ] )

	# Save df2 to a path
	path_df2 = f"/tmp/ketl_spark_utils_df2_{uuid.uuid4().hex[:8]}.parquet"
	df_save ( df2, path_df2 )

	# Union all three DFs, with allowMissingColumns = True
	union_df = df_union_all_by_name ( df1, path_df2, df3, spark = spark_session )

	expected_data = ( df.collect () for df in [ df1, df2, df3 ] )
	expected_data =  list ( tuple ( row ) for df in expected_data for row in df )
	expected_schema = set ( df1.columns + df2.columns + df3.columns )

	assert_that ( set ( union_df.columns ), "Union DF has the right columns" )\
		.is_equal_to ( expected_schema )
	
	assert_that ( union_df.count (), "Union DF has the right size" )\
		.is_equal_to ( len ( expected_data ) )

	assert_that ( set ( tuple ( row ) for row in union_df.collect () ), "Union DF has the right data" )\
		.is_equal_to ( set ( expected_data ) )

