"""
Helpers used to build tabular source mappers and related entities.
"""

import logging
from collections.abc import Callable
from functools import reduce
from typing import Any

from pyspark.sql import DataFrame

from ketl.core import (ConstantTripleMapper, GraphTriple, ValueConverter,
                       ValueMapperBase)
from ketl.spark.utils import df_save
from ketl.tabmap.core import (ColumnValueMapper, RowTripleMapper,
                              RowValueMapper, SparkDataFrameMapperBase)

log = logging.getLogger ( __name__ )


def row_value_mapper ( 
	fun: Callable [ [ dict[ str, Any ] ], Any|None ]
) -> RowValueMapper:
	"""
	Builds a :class:`ketl.tabmap.RowValueMapper` from a function that extracts a value from a row dictionary.

	The function `fun` follows the contract of the :meth:`ketl.tabmap.RowValueMapper.value` method, ie, it 
	receives a non-empty row dictionary and None results are ignored.

	This value extraction function doesn't receive a converter, for the conversion is dealt with
	by the mapper that we generate, in the usual way, described in :class:`ketl.tabmap.RowValueMapper`. If
	you need a custom conversion logic, then define a value mapper on your own, don't use this
	helper.

	Similarly, the other parameters are passed to the constructor of :class:`ketl.tabmap.RowValueMapper`.
	"""
	class FunRowValueMapper ( RowValueMapper ):
		def __init__ ( self ):
			super().__init__ ()

		def value ( self, row_dict: dict [ str, Any ], converter: ValueConverter = None ) -> Any | None:
			value = fun ( row_dict )
			if converter: value = converter.serialize ( value )
			return value
	
	return FunRowValueMapper ()


def row_triple_mapper (
	extractor: Callable [ [ dict[ str, Any ] ], Any | None ] | RowValueMapper | str,
	property: str
) -> RowTripleMapper:
	"""
	A simple helper that chains :func:`row_value_mapper` and :meth:`ketl.tabmap.RowValueMapper.to_triple_mapper`.

	The extractor can be a function to pick a value from a row dictionary, an existing row value mapper
	to be extended with a 'from'-related triple mapper, or a string that represents a column ID and 
	is used to return a :class:`ketl.tabmap.ColumnValueMapper`-based triple mapper.
	"""
	row_val_map = None
	if isinstance ( extractor, RowValueMapper ):
		row_val_map = extractor
	elif isinstance ( extractor, str ):
		row_val_map = ColumnValueMapper ( column_id = extractor )
	else:
		row_val_map = row_value_mapper ( fun = extractor )

	return row_val_map.to_triple_mapper ( property = property )


def edge_source_row_triple_mapper ( 
	extractor: Callable [ [ dict[ str, Any ] ], Any | None ] | RowValueMapper | str
) -> RowTripleMapper:
	"""
	Helper to build a :class:`ketl.tabmap.RowTripleMapper` for an edge source (ie, for a triple with the 
	:attr:`GraphTriple.FROM_KEY` property).

	This leverages :func:`row_triple_mapper`, so the `extractor` param has the same meaning.
	"""
	return row_triple_mapper ( extractor, property = GraphTriple.FROM_KEY )

def edge_target_row_triple_mapper (
	extractor: Callable [ [ dict[ str, Any ] ], Any | None ] | RowValueMapper | str
) -> RowTripleMapper:
	"""
	Helper to build a :class:`ketl.tabmap.RowTripleMapper` for an edge target (ie, for a triple with the 
	:attr:`GraphTriple.TO_KEY` property).

	This works the same as :func:`edge_source_row_triple_mapper`.
	"""
	return row_triple_mapper ( extractor, property = GraphTriple.TO_KEY )


def edge_id_row_value_mapper (
	type_id: str,
	from_column_id: str,
	to_column_id: str,
) -> RowValueMapper:
	"""
	Builds an edge ID mapper based on two columns reporting the edge endpoints.
	"""
	def extractor ( row: dict [ str, Any ] ) -> str:
		from_id, to_id = row.get ( from_column_id ), row.get ( to_column_id )
		if not from_id or not to_id:
			raise ValueError ( f"Empty value in edge from/to column '{from_column_id}', '{to_column_id}'" )
		return edge_id ( type_id, from_id, to_id )
	
	return row_value_mapper ( extractor )\
		.with_column_ids ( [ from_column_id, to_column_id ] )
		

def edge_auto_id_row_value_mapper (
	property_mappers: list[ ConstantTripleMapper | RowValueMapper ]
) -> RowValueMapper:
	"""
	Helper to build edge IDs by searching :attr:`GraphTriple.TYPE_KEY`, :attr:`GraphTriple.FROM_KEY` and :attr:`GraphTriple.TO_KEY` 
	into the provided property mappers and using these mappers to build the edge ID. The values provided
	by these mappers are used with :func:`edge_id`.
	"""
	def find_mapper ( prop_key: str ) -> ValueMapperBase:
		"""
		Finds a mapper by property key
		"""
		mapper = next ( ( pm for pm in property_mappers if pm.property == prop_key ), None )
		if not mapper:
			raise ValueError ( f"edge_auto_id_row_value_mapper(): can't find property mapper for '{prop_key}'" )
		return mapper

	def extractor ( 
		mapper: ConstantTripleMapper | RowValueMapper, row: dict [ str, Any ]
	) -> str:
		"""
		Extracts an ID portion based on its mapper
		"""
		if isinstance ( mapper, ConstantTripleMapper ):
			return mapper.value ()
		elif isinstance ( mapper, ValueMapperBase ):
			return mapper.value ( row )
		raise ValueError ( f"edge_auto_id_row_value_mapper(): unsupported mapper type {type(mapper)}" )

  # Main
	#

	if not property_mappers:
		raise ValueError ( "edge_auto_id_row_value_mapper(): no property mappers given" )
	
	# Get the ID component mappers
	(type_map, from_map, to_map) = (
		find_mapper ( GraphTriple.TYPE_KEY ),
		find_mapper ( GraphTriple.FROM_KEY ),
		find_mapper ( GraphTriple.TO_KEY )
	)

	# Add them if available from the underlying mappers.
	col_ids = [ 
		col for pm in ( type_map, from_map, to_map ) if ( isinstance ( pm, RowValueMapper ) and pm.column_ids )
		for col in pm.column_ids 
	]

	# Component extractors to be used by the final extractor to compose the edge ID
	(type_extractor, from_extractor, to_extractor) = (
		lambda row: extractor ( type_map, row ),
		lambda row: extractor ( from_map, row ),
		lambda row: extractor ( to_map, row )
	)

	# Here it is
	return row_value_mapper (
		fun = lambda row: edge_id ( type_extractor ( row ), from_extractor ( row ), to_extractor ( row ) )
	).with_column_ids ( col_ids )


def edge_id ( type_id: str, from_id: str, to_id: str ) -> str:
	"""
	Simple helper to build a common edge ID from a composite key, eg, `encodesProtein:GENE001-PROTEIN001`.
	
	TODO: add an option to skip rows with empty endpoints.
	"""
	if not ( type_id and from_id and to_id ):
		raise ValueError ( 
			f"Cannot build edge ID from empty type/from/to IDs (tuple: \"{type_id}\", \"{from_id}\", \"{to_id}\")"
		)
	return f"{type_id}:{from_id}-{to_id}"


def df_mappers_chain ( *df_mappers: SparkDataFrameMapperBase ) -> SparkDataFrameMapperBase:
	"""
	Chains multiple :class:`ketl.tabmap.SparkDataFrameMapperBase` instances into a single one, which 
	applies a union of the triples coming from the underlying mappers.

	In the current version of KETL, the input to this function is likely to be :class:`ketl.tabmap.SparkDataFrameMapper`,
	since the only useable concrete subclass of the base.
	"""
	if not df_mappers:
		raise ValueError ( "df_mappers_chain(): no mappers given" )
	if len ( df_mappers ) == 1:
		return df_mappers [ 0 ]
	
	class ChainedDFMapper ( SparkDataFrameMapperBase ):
		def __init__ ( self, mappers: list[SparkDataFrameMapperBase] ):
			super().__init__ ()
			self.mappers = mappers

		def _map ( self, df: DataFrame ) -> DataFrame:
			# df is already prepared by map(). We call the inner _map(), not map(), so they
			# don't prepare (eg, rebalance) it again. We don't touch their rebalance_input either,
			# since they might be used elsewhere too.
			#
			# TODO: This send rows back/forth between Python and Spark for how many times as many
			# mappers we have. A different approach might be using a single mapInPandas() function, 
			# which calls the map_pandas_batch() functions in each SparkDataFrameMapper. This can
			# only work in the case we have SparkDataFrameMapper only as mappers, and requires
			# the inner map_pandas_batch() is taken out of SparkDataFrameMapper.map()
			# 
			return reduce ( DataFrame.union, [ mapper._map ( df ) for mapper in self.mappers ] )

		def map ( self, df: DataFrame, out_path: str | None = None ) -> DataFrame:
			if not out_path:
				# Lazy result: we can't know when it'll be consumed, so caching is up to the caller
				return super().map ( df )

			# The inner mappers read the input multiple times, so let's compute it only once.
			# We can do it here, since the save makes it an action and then we can unpersist.
			in_df = self._prepare_input ( df )
			do_cache = not in_df.is_cached
			if do_cache: in_df = in_df.cache ()
			try:
				triple_df = self._map ( in_df )
				log.info ( f"Saving mapped data frame to \"{out_path}\"" )
				df_save ( triple_df, out_path )
				# Still valid after unpersist(), it's just recomputed if used again
				return triple_df
			finally:
				# Un-cache only if it was cached by us. In this case, this playe nicely with 
				# rebalance. Else, we don't know if the already in-place cache is still needed
				if do_cache: in_df.unpersist ()

	return ChainedDFMapper ( mappers = list ( df_mappers ) )
