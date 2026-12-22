"""
You can configure a workflow either with a module like this, or via YAML (see `config.yml`).

The latter is simpler, the Python way is more expressive and more powerful. HOWEVER,  it is well-known
that Python-based configuration is less secure too; if you use it, be sure you're in control of 
who writes the config and who reads it.

Note that the NeoLoader configuration is in `mapping.py`, since this is more related to 
mapping than config and doesn't depend much on the target DB.

"""

import os

import neo4j
from pyspark.sql import SparkSession


def get_spark_session ( app_name_postfix: str = "" ) -> SparkSession:
	"""
	Returns a Spark session, configured for an app name that is like the 
	`app_name_postfix`. 
	
	This can be used either for one app and one session per a whole SnakeMake workflow
	(see `/tests/resources/tabmap-test.snakefile`), or for one session per SnakeMake rule.

	The former typically requires `--force-use-threads` in SnakeMake, since Spreading a single
	Spark app over multiple client processes doesn't work well.

	On the other hand, the per-rule model allows for a Snake workflow where non-Spark rules
	can spawn multiple parallel processes.
	"""
	if app_name_postfix and not app_name_postfix.startswith ( ("_", "-", ".", ":", "/") ):
		app_name_postfix = ":" + app_name_postfix
	return SparkSession.builder\
		.master( os.getenv ( "SPARK_MASTER_URL", "local[*]" ) )\
		.appName( "ketl-ensembl" + app_name_postfix )\
		.config( "spark.executor.memory", os.getenv ( "SPARK_CLI_RAM", "1G" ) )\
		.config( "spark.cores.max", os.getenv ( "SPARK_CLI_CORES_MAX", "4" ) )\
		.config( "spark.executor.cores", os.getenv ( "SPARK_CLI_CORES", "2" ) )\
		.getOrCreate()


def create_neo4j_driver () -> neo4j.AsyncDriver:
	driver = neo4j.AsyncGraphDatabase.driver ( 
		os.getenv ( "NEO4J_URL", "bolt://localhost" ),
		auth = ( 
			os.getenv ( "NEO4J_USER", "neo4j" ), 
			os.getenv ( "NEO4J_PASSWORD", "" )
		)
	)
	return driver
