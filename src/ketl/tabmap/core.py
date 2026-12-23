"""
Tabular/CSV mapping tools for KnetMiner ETLs
"""

import logging
from abc import ABC, abstractmethod
from typing import Any, Dict, Iterator, override

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType, StructField, StructType

import ketl.helpers as khelper
from ketl.core import (ConstantTripleRule, DataSourceMapperBase, GraphTriple, TripleRuleMixin,
                       SparkDataFrameTypes, ValueConverter, ValueRuleABC)
from ketl.spark.utils import df_save

log = logging.getLogger ( __name__ )


class RowValueRule ( ValueRuleABC ):
	"""
	Row-oriented value rule (Abstract class).

	Maps a row to a value, based on one or more column values.
	"""
	def __init__ ( self ):
		# We don't call super(), since this is used in multiple inheritance
		ValueRuleABC.__init__ ( self )
		self.column_ids: list [ str ] | None = None

	@abstractmethod
	def value ( self, row_dict: dict [ str, Any ], converter: ValueConverter = None ) -> Any | None:
		"""
		The method that does the job of mapping a row to a value.

		As for all the value rules, this should return a value that, possibly, is serialised by means
		of a :class:`ketl.ValueConverter` before saving to a final target (triple data frame, knowledge
		graph format, graph database, etc). If the value returned by this method is None or an empty string,
		it's typically ignored.

		The row_dict parameter is always guaranteed to be non-empty, since the data source mappers like
		:class:`ketl.tabmap.SparkDataFrameMapper` skip empty rows.

		If `converter` is set, the method turns an initial value into a serialised string (see the docstring
		of :class:`ketl.ValueConverter`). This should be set for regular properties and not for 
		properties like node :attr:`ketl.GraphTriple.ID_KEY` or edge :attr:`ketl.GraphTriple.TYPE_KEY`.

		The method can be affected by :meth:`with_value_wrapper` (again, see `ValueRuleABC`).
		"""

	def with_column_ids ( self, column_ids: list [ str ] ) -> "RowValueRule":
		"""
		The list of column IDs that this rule depends on. This is used by components
		like :class:`ketl.tabmap.SparkDataFrameMapper`, to know the tabular input schema. As explained
		there, if column IDs aren't specified, the data source mappers load all the columns in the input, with 
		a possible impact on performance.

		This is a fluent style setter, it returns `self`.
		"""
		self.column_ids = column_ids
		return self

	def to_triple_rule ( self, property: str ) -> "RowTripleRule":
		"""
		Helper to build a :class:`ketl.tabmap.RowTripleRule` from this row value rule, by combining it with the provided property.

		This is useful to build triple rules from value rules, without having to re-implement the value mapping logic
		in the triple rule.
		"""
		parent = self
		class TripleRuleWrapper ( RowTripleRule ):
			def __init__ ( self ):
				super().__init__ ( property )

			def value ( self, row_dict: dict [ str, Any ], converter: ValueConverter = None ) -> Any | None:
				return parent.value ( row_dict, converter )		
		return TripleRuleWrapper ().with_column_ids ( self.column_ids )
	
# /RowValueRule


class RowTripleRule ( RowValueRule, TripleRuleMixin ):
	"""
	Row-oriented triple rule (Abstract class).
	
	This is similar to :class:`ketl.TripleRuleMixin`, and it can be used to make graph triple
	rules from tabular row value rules.
	"""
	def __init__ ( 
		self,
		property: str,
	):
		"""
		For details about the parameters, see :class:`ketl.tabmap.RowValueRule` 
		and :class:`ketl.TripleRuleMixin`.
		"""
		super().__init__ ()
		self._init_property ( property )

	@override
	def triple ( self, triple_id: str, row_dict: dict [ str, Any ], converter: ValueConverter = None ) -> GraphTriple | None:
		"""
		Builds a :class:`ketl.GraphTriple` for this row, based on the value returned by :meth:`value()`.
		Returns `None` the value mapping returns `None` (after massages like serialisation).

		The `converter` parameter is forwarded to the `value()` method. If the latter returns None
		(possibly, after serialisation), then None is returned here too.
		"""

		prop_value = self.value ( row_dict, converter )
		if prop_value is None: return None
		return GraphTriple ( triple_id, self.property, prop_value )
# /RowTripleRule


class ColumnValueRule ( RowValueRule ):
	"""
	Column-oriented value rule. 
	
	This is to be used to map a column value from a table row.
	This basic rule only returns the mapped value, see :class:`ketl.tabmap.ColumnTripleRule` for an extension
	that builds a :class:`ketl.GraphTriple`.

	"""
	def __init__ ( 
		self,
		column_id: str, 
	):
		RowValueRule.__init__ ( self )
		self.with_column_ids ( [ column_id ] )

	def value ( self, row_dict: dict [ str, Any ], converter: ValueConverter = None ) -> Any | None:
		"""
		Maps a data frame row (in the form `col: <value>`) to the target column value.

		We expect a row dictionary here, rather than a row array, since that's easier to
		manage in case you need to deal with other columns.

		As said above, if this return None or an empty string, data source mappers usually ignore it.

		Moreover, this assumes `row_dict` to be non-empty.
		"""
		if self.column_id not in row_dict: return None
		value = row_dict.get ( self.column_id )
		if converter: value = converter.serialize ( value )
		return value
	
	@property
	def column_id ( self ) -> str:
		"""
		Read-only property for the column ID that this rule maps from.

		This is a convenience property that wraps the first element of :attr:`column_ids`.
		"""
		return self.column_ids [ 0 ]
	
	def to_triple_rule ( self, property: str = None ) -> "ColumnTripleRule":
		"""
		This is like :class:`ketl.tabmap.RowValueRule.to_triple_rule`, except the property defaults
		to :attr:`column_id`, if not provided, and the returned rule is the more specific column triple
		rule.
		"""
		result = ColumnTripleRule ( self.column_id, property )
		if self._value_wrapper is not None:
			# We need to propagate this too
			result.with_value_wrapper ( self._value_wrapper )
		return result

# /ColumnValueRule



class ColumnTripleRule ( ColumnValueRule, RowTripleRule ):
	"""
	Column-oriented triple rule. 
	
	This is to be used to map a column value from a table row into a graph triple.

	You can instantiate this directly, or use :meth:`ketl.tabmap.ColumnValueRule.to_triple_rule` 
	"""
	def __init__ ( 
		self,
		column_id: str, 
		property: str|None = None
	):
		"""
		If the property (ID) is omitted, it defaults to `column_id`.
		"""
		# We don't call super() here, cause we don't want to mess up with the damn MRO.
		# Introduce an initialisation helper in ColumnValueRule if needed.
		ColumnValueRule.__init__ ( self, column_id )

		# Similarly, We're not calling the RowTripleRule's constructor
		self._init_property ( property if property else column_id )


class SparkDataFrameMapperBase ( DataSourceMapperBase[DataFrame] ):
	"""
	Base class to define the essential elements in a mapper that maps a :class:`pyspark.sql.DataFrame` 
	into another DataFrame, consisting of a set of :class:`ketl.GraphTriple` rows.

	## Attributes
	- `mapper_name`: a name for this mapper, used in logging and error messages. Defaults to the class name.
	- `rebalance_input`: see :meth:`with_rebalance_input`. Defaults to True.
	"""

	def __init__ ( self ):
		self.mapper_name = self.__class__.__name__
		self.rebalance_input = True

	@abstractmethod
	@override
	def _map ( self, df: DataFrame ) -> DataFrame:
		"""
		Template method to do the mapping to triples. The public interface for this is
		:meth:`map`.

		Implementations can assume that `df` was already prepared by :meth:`_prepare_input`.
		"""

	def _prepare_input ( self, df: DataFrame ) -> DataFrame:
		"""
		Called by :meth:`map` before :meth:`_map`, to prepare the input data frame.

		By default, if :attr:`rebalance_input` is set, this rebalances the input partitions,
		using the "rebalance" hint (available since Spark 3.2). This is because Spark sizes
		partitions based on bytes, so small inputs usually end up in a single partition. That's fine
		for Spark's native operations, but the mapping is per-row Python code (which Spark can't
		see the cost of), which in such a case would run on a single core.
		"""
		return df.hint ( "rebalance" ) if self.rebalance_input else df

	def map ( self, df: DataFrame, out_path: str | None = None ) -> DataFrame:
		"""
		This defaults calls :meth:`_prepare_input`, then :meth:`_map` and then, if `out_path` isn't void,
		it saves whatever results came from the mapping into the specified file. The latter calls
		:func :`df_save`

		**WARNING**: if you provide an output path, then the mapping won't be lazy anymore, the
		result triple DF will actually be materialised and saved.

		TODO: the save functionality was initially in `GenericTabFileMapper`, move the pertinent tests
		under this class's tests.
		"""

		triple_df = self._map ( self._prepare_input ( df ) )
		if not out_path: return triple_df

		log.info ( f"Saving mapped tab file to \"{out_path}\"" )
		df_save ( triple_df, out_path )
		return triple_df


	def with_mapper_name ( self, mapper_name: str ) -> "SparkDataFrameMapperBase":
		"""
		Fluent style setter for the mapper name. This is used in logging and error messages.
		"""
		self.mapper_name = mapper_name
		return self

	def to_tab_file_mapper ( self, spark_options: Dict[str, Any] | None = None ) -> "GenericTabFileMapper":
		"""
		Helper to build a :class:`ketl.tabmap.GenericTabFileMapper` from this Spark DataFrame mapper.
		"""
		return GenericTabFileMapper ( 
			data_frame_mapper = self,
			spark_options = spark_options
		)


class SparkDataFrameMapper ( SparkDataFrameMapperBase ):
	"""
	The Spark DataFrame mapper.
	
	This is the main class to map a Spark DataFrame into a set of KG node/relationship properties
	(ie, triples).

	It uses a :class:`ketl.tabmap.ColumnValueRule` to build the triple ID, and a list of :class:`ketl.tabmap.ColumnTripleRule`
	to build the node/relationship properties.
	
	The output is a new DataFrame with the three columns  
	:py:attr:`ketl.GraphTriple.DATAFRAME_SCHEMA_LIST`.
	
	Of course, this is compatible with Spark and can be further processed.

	TODO: validate against required properties, eg, type, from/to.
	"""

	class AutoEdgeId:
		"""
		Marker to tell that the ID rule should be auto-generated, using the prefix provided here
		"""
		def __init__ ( self, prefix: str = None ):
			self.prefix = prefix


	def __init__ ( 
		self, 
		id_rule: RowValueRule | AutoEdgeId | None, 
		triple_rules: list[ RowTripleRule|ConstantTripleRule ] | None,
	):
		"""
		## Parameters

		- `id_rule`: the :class:`ketl.tabmap.RowValueRule` to build the triple ID.
		If it's AutoEdgeId or None, it will use :func:`ketl.tabmap.helper.edge_auto_id_row_value_rule`
		with the given prefix. **WARNING**: these only makes sense for relationship/edge mappers, not for nodes.

		- `triple_rules`: a list of row triple rules or constant triple rules, to be used to build the
		result. This constructor creates `row_rules` and `const_rules` from this list, to be used internally
		and as a convenience to the outside.
		"""

		super().__init__ ()

		self.id_rule = id_rule

		# Let's setup the rules
		self._set_triple_rules ( triple_rules )

		# Now, let's see what we have for the ID rule
		#
		if not self.id_rule: self.id_rule = SparkDataFrameMapper.AutoEdgeId ()
		if isinstance ( self.id_rule, SparkDataFrameMapper.AutoEdgeId ):
			prefix = self.id_rule.prefix
			
			# TODO: This is a dirty trick to avoid circular imports. We should rearrange the tabmap modules,
			# but I'm not sure I should send this class and TabFileMapper in a separate module, 
			# just because of this issue.
			from ketl.tabmap.helpers import edge_auto_id_row_value_rule

			self.id_rule = edge_auto_id_row_value_rule ( self.triple_rules )

			if prefix:
				self.id_rule.with_value_wrapper ( khelper.string_value_wrapper ( prefix = prefix ) )

		# This prepares the feature, the rest has to be initialised by map()
		self.use_column_ids = False
		self._row_rule_keys = None


	def _map ( self, df: DataFrame ) -> DataFrame:
		def map_pandas_batch ( pdf_iter: Iterator [ pd.DataFrame ] ) -> Iterator [ pd.DataFrame ]:
			"""
			Maps batches of Pandas data frames (coming from the original DF) into batches of 
			Pandas DF triples, using the mapping rules.

			This is a 1:N transformation (a single input row can yield zero or more triple rows), optimised
			via `mapInPandas`, which avoids the array-then-explode pattern that a plain (scalar)
			UDF would need, and moves data between the JVM and Python in Arrow-serialised batches, rather
			than one pickled row at a time.

			@param pdf_iter: an iterator of pandas data frames, each one a batch of input rows, with
			columns corresponding to `self._row_rule_keys`.

			@return: an iterator of pandas data frames, each with columns `id`, `key`, `value`,
			corresponding to :class:`ketl.GraphTriple`, one row per property.
			"""
			for pdf in pdf_iter:
				triple_rows = []

				for selected_row in pdf.itertuples ( index = False, name = None ):
					row_dict = {
						k: ( None if pd.isna ( v ) else v )
						for k, v in zip ( self._row_rule_keys, selected_row )
					}
					if log.isEnabledFor ( logging.DEBUG ):
						log.debug ( f"map_pandas_batches() row_dict: {row_dict}" )

					try:
						# The node or relationship ID
						triple_id = self.id_rule.value ( row_dict )

						if not triple_id: continue

						for row_rule in self._row_rules:
							triple = row_rule.triple ( triple_id, row_dict, khelper.converter_if_needed ( row_rule ) )
							if triple is not None:
								triple_rows.append ( [ triple_id, triple.key, triple.value ] )

						# And now the constants
						for const_rule in self._const_rules:
							triple = const_rule.triple ( triple_id, khelper.converter_if_needed ( const_rule ) )
							if triple is not None:
								triple_rows.append ( [ triple_id, triple.key, triple.value ] )

					except Exception as ex:
						raise RuntimeError ( f"Error: {ex} while mapping the row: {row_dict}" ) from ex

				yield pd.DataFrame ( triple_rows, columns = GraphTriple.DATAFRAME_SCHEMA_LIST )


		### The body
		#

		try:
			self._init_row_rule_keys ( df )

			out_schema = StructType ([
				StructField ( "id", StringType(), False ),
				StructField ( "key", StringType(), False ),
				StructField ( "value", StringType(), True )
			])

			# Input partitioning is done by map() -> _prepare_input()
			selected_df = df.select ( *self._row_rule_keys )
			out_df = selected_df.mapInPandas ( map_pandas_batch, schema = out_schema )

			return out_df

		except Exception as ex:
			raise RuntimeError ( f"Error: {ex} while mapping with the mapper '{self.mapper_name}'" ) from ex


	def with_use_column_ids ( self, use_column_ids: bool = True ) -> "SparkDataFrameMapper":
		"""
		If set, :meth:`RowValueRule.column_ids` are used to project only the columns from the input DataFrame that are
		needed. By default (this flag set to False), all such columns are loaded, passed to the row rules and then they
		decide which ones to use. In most cases you'll be using all or almost all the input's columns, and even
		if that isn't the case, the default behaviour can be a performance issue only with very wide tables.
		
		This is a fluent style setter, it returns `self`.
		"""
		self.use_column_ids = use_column_ids
		return self
	
	def _init_row_rule_keys ( self, df: DataFrame ) -> None:
		"""
		If :attr:`use_column_ids` is set, this initialises :attr:`_row_rule_keys` with the union of all the column IDs
		used by the row rules and the ID rule. Otherwise, it uses all the columns in the input `DataFrame`. 
		This is used by :meth:`_map` to project the input DataFrame to only the columns that are needed by the mapping rules.
		"""
		if not self.use_column_ids:
			# We use all the columns, so we just take them from the DF schema.
			self._row_rule_keys = df.schema.names
			return
		
		# First, enforce that all the row rules have them
		for row_rule in self._row_rules:
			if not row_rule.column_ids:
				raise ValueError ( f"SparkDataFrameMapper: use_column_ids is True, but rule {row_rule} doesn't have column_ids set" )

		self._row_rule_keys = [ col_id for cmap in self._row_rules for col_id in cmap.column_ids ]
		self._row_rule_keys.extend ( self.id_rule.column_ids )
	

	@property
	def row_rules ( self ) -> list [ RowTripleRule ]:
		"""
		Read-only property telling the row rules used in this mapper.
		This is set by :meth:`triple_rules` (or by the constructor).
		"""
		return self._row_rules
	
	@property
	def const_rules ( self ) -> list [ ConstantTripleRule ]:
		"""
		Read-only property telling the constant triple rules used in this mapper.
		This is set by :meth:`triple_rules` (or by the constructor).
		"""
		return self._const_rules
	
	@property
	def triple_rules ( self ) -> list [ RowTripleRule | ConstantTripleRule ]:
		"""
		Read-only property telling all the rules used in this mapper, both row and constant ones.
		"""
		return self._row_rules + self._const_rules
	
	def _set_triple_rules ( self, rules: list [ RowTripleRule | ConstantTripleRule ] | None ) -> None:
		"""
		Sets all the row value and constant triple rules. After this, they're available both as `triple_rules` 
		and `row_rules` + `const_rules`.
		"""
		if rules is None: rules = []
		self._row_rules = [ m for m in rules if isinstance ( m, RowTripleRule ) ] 
		self._const_rules = [ m for m in rules if isinstance ( m, ConstantTripleRule ) ]

	def to_tab_file_mapper ( self, spark_options: Dict[str, Any] | None = None ) -> "TabFileMapper":
		"""
		Override of :meth:`SparkDataFrameMapperBase.to_tab_file_mapper`, to return the more specific type
		:class:`ketl.tabmap.TabFileMapper`.
		"""
		return TabFileMapper ( 
			id_rule = self.id_rule,
			triple_rules = self.triple_rules,
			spark_options = spark_options
		)

# /SparkDataFrameMapper



class TabFileLoader:
	"""
	Helper to load a CSV/TSV into a Spark :class:`spark.sql.DataFrame`.

	This is a convenience wrapper of `spark.read.otions( ... ).csv( file_path )`, with
	fields to manage loading options and the table schema.

	TODO: this was introduced after `GenericTabFileMapper` and we haven't written specific
	tests for it.
	"""

	DEFAULT_SPARK_OPTIONS = {
		"header": True,
		"delimiter": "\t",
		"inferSchema": True,
		"comment": "#"
	}

	def __init__ (
		self,
		spark_options: Dict[str, Any] | None = None
	):
		"""
		## Parameters:

		- spark_options: options passed to :meth:`SparkSession.read.options`. If null, we use 
			:attr:`DEFAULT_SPARK_OPTIONS`. If specified, it will override those defaults.

		## Attributes:

		- `data_frame_types`: when set with a :class:`ketl.SparkDataFrameTypes`, it uses the 
		defined col -> spec mappings to deal with the data frame that is loaded from the file. As said
		elsewhere, at the moment we use this to allow for casting the input columns into desired types. 
		**WARNING**: this is only applied if the 'inferSchema' option is set to False.

		TODO: we don't support files without headers. While we plan to do it at some point, 
		files like that are stupidly lazy, you shouldn't create them and if you get them 
		from third parties, you should write your own scripts to fix them. For the time being, 
		if you set "header" to False in `spark_options`, you'll get an error.
		"""
		self.spark_options = spark_options
		self.spark_data_frame_types: SparkDataFrameTypes | None = None	

	def load_data_frame (
		self,
		spark: SparkSession, 
		file_path: str
	) -> DataFrame :
		"""
		Loads a file into a Spark data frame.

		## Parameters

		- `spark`: the Spark session to use for the operation. TODO: a session initialiser to be used in workflow 
		descriptors such as Snakefiles.
		- `file_path`: the path to the tabular file to load (TSV or CSV)

		## Return	
		The Spark DF corresponding to the file contents, which is based on `spark.read.csv(file_path)`.
		According to Spark code, the happens lazily or eagerly, depending on the `inferSchema` options.

		TODO: we don't support files without headers. While we plan to do it at some point, 
		files like that are stupidly lazy, you shouldn't create them and if you get them 
		from third parties, you should write your own scripts to fix them. For the time being, 
		if you set "header" to False in `spark_options`, you'll get an error.
		"""

		# Fix the options, override defaults if requested
		#
		opts = TabFileLoader.DEFAULT_SPARK_OPTIONS.copy ()
		if self.spark_options:
			opts.update ( self.spark_options )
		
		if not opts.get ( "header", True ):
			raise ValueError ( "TabFileMapper: doesn't support files without headers yet" )
		
		log.info ( f"Mapping tab file \"{file_path}\"" )
		result_df = spark.read.options ( **opts ).csv ( file_path )

		# Work out an explicit schema.
		#
		if not opts.get ( "inferSchema", True ):
			if self.spark_data_frame_types:
				log.info ( f"Casting the input file to the specified SparkDataFrameTypes" )
				result_df = self.spark_data_frame_types.cast_df ( result_df )
				log.debug ( f"Schema after casting: {result_df.schema}" )

		return result_df
	# /GenericTabFileMapper	
# /TabFileLoader	

TabFileLoader.DEFAULT = TabFileLoader ()
"""
The default instance for the tab loader
"""

class GenericTabFileMapper:
	"""
	A tabular file mapper.

	Maps files like TSV/CSV into a data frame of :class:`ketl.GraphTriple` rows, 
	by using :class:`ketl.tabmap.SparkDataFrameMapperBase`.

	Most of the times, you'll be using :class:`ketl.tabmap.TabFileMapper`, which is a subclass 
	of this one that creates and uses a :class:`ketl.tabmap.SparkDataFrameMapper` to do the job, 
	ie, it's based on mapping a file to a single node or edge type.

	In contrast, this class is more generic and can be used to wrap data frame mappers like
	the one obtained from chaining multiple :class:`ketl.tabmap.SparkDataFrameMapper` 
	(see the `helpers` module).

	"""
	def __init__ (
		self,
		data_frame_mapper: SparkDataFrameMapperBase,
		spark_options: Dict[str, Any] | None = None,
	):
		"""
		## Parameters:
		 
		- data_frame_mapper: a :class:`ketl.tabmap.SparkDataFrameMapperBase` that does the job of mapping
			the input data frame into a data frame of triples.

		- spark_options: see my parent, :class:`TabFileLoader`.

		## Attributes:

		- `tab_file_loader` a :class:`TabFileLoader` used in :meth:`map` to load a data frame from a tab file and
		then map it to triples. This can be used to change the TSV/CSV loading behaviour via fields like
		`tab_file_loader.spark_options` or `data_frame_types`

		"""
		self.data_frame_mapper = data_frame_mapper
		self.tab_file_loader = TabFileLoader ( spark_options )


	def map ( self, spark: SparkSession, file_path: str, out_path: str | None = None ) -> DataFrame:
		"""
		Does the job and returns a Spark data frame representing the mapped triples.

		As said above, this is essentially a wrapper of :meth:`ketl.tabmap.SparkDataFrameMapperBase.map`.

		## Parameters:

		- spark: it needs a Spark session to work with. This is passed to :fun:`df_load_from_tab_file`. 
		- file_path: the path to the input tabular file (CSV/TSV). Passed to :fun:`df_load_from_tab_file`.
		- out_path: if given, the mapped data frame is saved (eg, as parquet) using the checkpointing	functions 
		  in `ketl.spark.utils`, as an intermediate that allows for building incremental workflows in `Snakemake` 
			or similar frameworks. This is achieved by calling `self.data_frame_mapper.map()`
		"""

		df = self.tab_file_loader.load_data_frame ( spark, file_path )

		# And eventually do the mapping
		triple_df = self.data_frame_mapper.map ( df, out_path )
		
		return triple_df
	# /map

# /GenericTabFileMapper


class TabFileMapper ( GenericTabFileMapper ):
	"""
	A tabular file mapper based on :class:`ketl.tabmap.SparkDataFrameMapper`.

	This is an extension of :class:`ketl.tabmap.GenericTabFileMapper` that creates and uses 
	a :class:`ketl.tabmap.SparkDataFrameMapper`, assuming you're mapping to a single node or edge type.

	As said above, this is the most common case.
	"""

	def __init__ ( 
		self,

		id_rule: RowValueRule | SparkDataFrameMapper.AutoEdgeId | None, 
		triple_rules: list[ RowTripleRule|ConstantTripleRule ] | None,

		spark_options: Dict[str, Any] | None = None,
	):
		"""
		## Parameters:
		- id_rule, triple_rules: passed to :class:`ketl.tabmap.SparkDataFrameMapper`, 
		  to map the file columns to triples.
		- spark_options: see the :class:`ketl.tabmap.GenericTabFileMapper` constructor.
		"""

		self.data_frame_mapper = SparkDataFrameMapper ( 
			id_rule, triple_rules
		)
		super().__init__ ( self.data_frame_mapper, spark_options )

	@property
	def id_rule ( self ) -> RowValueRule:
		"""
		Convenience property to get the ID rule from the internal :class:`ketl.tabmap.SparkDataFrameMapper`.
		Note that if this mapper was initialised with :class:`ketl.tabmap.SparkDataFrameMapper.AutoEdgeId`, 
		this will return the corresponding rule that was created to support this mode. 
		"""
		return self.data_frame_mapper.id_rule
	

	@property
	def row_rules ( self ) -> list [ ColumnTripleRule ]:
		"""
		Convenience property to get the row rules from the internal :class:`ketl.tabmap.SparkDataFrameMapper`.
		"""
		return self.data_frame_mapper.row_rules
	
	@property
	def const_rules ( self ) -> list [ ConstantTripleRule ]:
		"""
		Convenience property to get the constant triple rules from the internal :class:`ketl.tabmap.SparkDataFrameMapper`.
		"""
		return self.data_frame_mapper.const_rules
	
	@property
	def triple_rules ( self ) -> list [ RowTripleRule | ConstantTripleRule ]:
		"""
		Convenience property to get all the rules from the internal :class:`ketl.tabmap.SparkDataFrameMapper`.
		"""
		return self.data_frame_mapper.triple_rules
		
# /TabFileMapper

