"""
Mapping rules and helpers for common types used in KnetMiner.
"""

from enum import StrEnum
from functools import cache

import ketl.tabmap.helpers as tbhelpers
from ketl.core import ConstantTripleRule
from ketl.tabmap.core import ColumnValueRule, RowTripleRule, RowValueRule


def accession_triple_rule (
	acc_source_rule: str|RowValueRule, acc_rule: str|RowValueRule
) -> RowTripleRule:
	"""
	Creates a property triple rule that creates the accession property for a node, ie, 
	something like: `$nodeId accession "ENSEMBL:ACC001"`

	## Parameters
	- `acc_source_rule`: the rule for the accession source. If it's a string, it will be the 
	  column ID where to take the source value from. If it's a :class:`RowValueRule`, 
		it will use the rule to gather the source value. If it's a string with the '!' prefix
		(eg, "!ENSEMBL"), it will be used as a constant value for the source.
	- `acc_rule`: the rule for the accession. Similarly to `acc_source_rule`, it can 
		be a string (column ID), a :class:`RowValueRule`, or a constant value with the '!' prefix.

	# Returns
	A :class:`ketl.tabmap.core.RowTripleRule` that creates the 'accessions' property for a node.
	"""
	if isinstance ( acc_source_rule, str ):
		if acc_source_rule.startswith ( "!" ):
			# The extractor will get a constant from this
			acc_source_rule = acc_source_rule [ 1: ]
		else:
			acc_source_rule = ColumnValueRule ( column_id = acc_source_rule )
	elif not isinstance ( acc_source_rule, RowValueRule ):
		raise ValueError ( f"accession_triple_rule(): acc_source_rule has invalid type {type(acc_source_rule)}" )
	
	# The same for the accession value
	if isinstance ( acc_rule, str ):
		if acc_rule.startswith ( "!" ):
			acc_rule = acc_rule [ 1: ]
		else:
			acc_rule = ColumnValueRule ( column_id = acc_rule )
	elif not isinstance ( acc_rule, RowValueRule ):
		raise ValueError ( f"accession_triple_rule(): acc_rule has invalid type {type(acc_rule)}" )
	
	def acc_extractor ( row: dict[str, str] ) -> str | None:
		acc_source = acc_source_rule if isinstance ( acc_source_rule, str ) \
			else acc_source_rule.value ( row )
		acc = acc_rule if isinstance ( acc_rule, str ) \
			else acc_rule.value ( row )
		if not ( acc_source and acc ): return None
		return f"{acc_source}:{acc}"

	return tbhelpers.row_triple_rule ( acc_extractor, "accessions" )


@cache
def data_source_triple_rule ( data_source: str ) -> ConstantTripleRule:
	"""
	Creates a property triple rule that creates the dataSource property for a node, ie, 
	something like: `$nodeId dataSources "ENSEMBL"`

	Returned values are cached.

	TODO: introduce this in tests and examples.

	"""
	return ConstantTripleRule ( property = "dataSources", constant_value = data_source )


class NCBITaxIDs ( StrEnum ):
	"""
	Enum for the NCBI Taxonomy IDs of the species used in KnetMiner.
	"""
	ARABIDOPSIS = "3702"
	WHEAT = "4565"


@cache
def tax_id_triple_rule ( tax_id: str ) -> ConstantTripleRule:
	"""
	Creates a constant triple rule that creates the taxId property for a node, ie, 
	something like: `$nodeId taxId "3702"`

	Returned values are cached.

	See :class:`NCBITaxIDs` for the IDs of the species commonly used in KnetMiner.
	"""
	return ConstantTripleRule ( property = "taxId", constant_value = tax_id )
