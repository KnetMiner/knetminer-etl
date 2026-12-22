"""
A sample/test config of tab mappers, to be used in an ETL workflow.
See tests/resources/tabmap-test.snakefile

"""
import ketl.helpers as khelpers
import ketl.tabmap.helpers as tbhelpers
from ketl.core import ConstantTripleRule
from ketl.tabmap.core import (ColumnTripleRule, ColumnValueRule,
                              TabFileMapper)

PROTEINS_MAPPER = TabFileMapper (
	id_rule = ColumnValueRule ( column_id = "accession" ),	
	triple_rules = [
		ColumnTripleRule ( column_id = "name", property = "hasProteinName" ),
		ColumnTripleRule ( "accession", "hasAccession" ),
		khelpers.type_triple_rule ( "Protein" ),
		ConstantTripleRule ( property = "source", constant_value = "SnakeTest" )
	],
	spark_options = { "inferSchema": False }
)

ENCODING_MAPPER = TabFileMapper (
	id_rule = None, # Auto-generated from relation type and endpoint IDs
	triple_rules = [
		tbhelpers.edge_source_row_triple_rule ( "gene accession" ),
		tbhelpers.edge_target_row_triple_rule ( "accession" ),
		ColumnTripleRule ( column_id = "link notes" ),
		# The PG relationship type
		khelpers.type_triple_rule ( "encodes-protein" ),
		ConstantTripleRule ( property = "source", constant_value = "SnakeTest" )
	],
	spark_options = { "inferSchema": False }	
)
