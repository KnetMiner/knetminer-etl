"""
KnetMiner ETL Tools

`ketl.*` is the root for a set of modules that we use to build KnetMiner knowledge graphs (KG).
Much of the implemented functionality is based on Spark.

The core module has basic interfaces and functions
"""

import json
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Callable, Generic, TypeVar, override

from pyspark.sql import DataFrame
from pyspark.sql.types import DataType


@dataclass ( frozen = True )
class GraphProperty:
	"""
	Core data structure to represent a knowledge graph node property or relationship property.

	
	# Attributes:
	
	- `key (str)`: The property key/name.

	- `value (Any)`: The property value. **WARNING**: in most of the KETL componenents, this
	stores a string/JSON representation of the actual value, as required by Spark DataFrames.
	This is not a `GraphProperty` requirement or `GraphTriple` requirement, just how we use these
	structures in most cases. See :class:`ketl.JSONBasedValueConverter`. This applies to regular 
	properties ONLY, not to special keys like :py:attr:`ketl.GraphProperty.TYPE_KEY`.
	"""

	TYPE_KEY = "@type"
	""""
	Represents the node label/type or relationship type
	"""

	FROM_KEY, TO_KEY = "@from", "@to"
	"""
	Represent the relationship keys used for the endpoint nodes
	"""

	key: str
	value: Any


@dataclass ( frozen = True )
class GraphTriple ( GraphProperty ):
	"""
	Core data structure to represent a knowledge graph property plus the ID of the node or relationship
	it belongs to.

	## Attributes
	- `id (str)`: The node or relationship ID.

	- key/value inherited from :class:`ketl.GraphProperty`. As said above, values are usually stored
	as string/JSON representations.
	"""

	ID_KEY = "id"
	"""
	**WARNING**: this is **deprecated**, just use 'id'. This was intended to be used as the name
	of the final KG property to be used as logical identifier.

	TODO: we ain't even using this in the Neoloader, introduce it there as an option.
	"""

	DATAFRAME_SCHEMA_LIST = [ ID_KEY, "key", "value" ]
	"""
	The list of columns usually used to represent a list of triples. Spark or Pandas represent triples
	as :class:`DataFrame` instances with these values as column headers.
	"""

	id: str

	def __init__ ( self, id: str, key: str, value: Any ):
		object.__setattr__ ( self, 'id', id )
		object.__setattr__ ( self, 'key', key )
		object.__setattr__ ( self, 'value', value )	

	def __repr__ ( self ) -> str:
		return f"GraphTriple(id={self.id}, key={self.key}, value={self.value})"


class PGElementType ( StrEnum ):
	"""PG-Format types to mark nodes/edges in JSONL.pg."""
	NODE = "node"
	EDGE = "edge"


class ValueConverter ( ABC ):
	"""
	KnetMiner ETL value converter base class.

	A value converter is used in the the ETL to convert a node/edge **property** value coming from a data source
  into a string representation, as it's required by Spark.
	When producing a final knowledge graph (in the PG-Format JSONL.pg or alike), 
	the same converter is used to convert the string representation back into the actual value.
	
	We provide with a the default implementation :class:`ketl.JSONBasedValueConverter` (see there).

	## Attributes:

	- `name`: The converter name (usually the class name). Used for debugging and alike.

	TODO: this could be a Python protocol.
	"""

	def __init__ ( self ):
		self.name: str = self.__class__.__name__

	@abstractmethod
	def serialize ( self, v: Any ) -> str | None:
		"""
		Serialises the input into a string representation, to be used by KETL components for internal
		representation. Eg, Spark :class:`DataFrame` stores values serialised this way.
		"""

	@abstractmethod
	def unserialize ( self, v: str ) -> Any:
		"""
		Goes from the serialized value back to the original value. To be used in cases like JSON export
		or database population.
		"""

	@classmethod
	def get_default ( cls ) -> "ValueConverter":
		"""
		Factory method to get the default value converter. If not set (eg, at the begin of an app), this
		is :class:`ketl.JSONBasedValueConverter`.
		"""
		if not hasattr ( cls, "_default" ):
			cls._default = JSONBasedValueConverter ()
		return cls._default
	
	@classmethod
	def set_default ( cls , default_converter: "ValueConverter" ):
		"""
		Factory method to configure the default value converter.
		"""
		cls._default = default_converter


class JSONBasedValueConverter ( ValueConverter ):
	"""
	JSON-based value converter for KETL.

	This uses :func:`json.dumps` and :func:`json.loads` to serialise/unserialise values to/from 
	JSON string representations.

	We usually set this as a default, which means, for instance, that all the string properties 
	in a :class:`GraphTriple` data frame are quoted with '"'.

	### empty and `None` values:
	* None and empty (eg, "") values are serialised to None and triple builders usually ignore them
	* If the `dumps` yields a None/empty value for some reason, None is returned here as well.
	* Similarly if :meth:`unserialize` gets a None/empty value, it returns back a None.
	"""

	def serialize ( self, v: Any ) -> str | None:
		"""See the class description for details."""
		if v is None: return None
		# Saving empty values isn't worth
		if v == "": return None
		result = json.dumps ( v )
		# Ditto
		if result is None or result == "": return None
		return result

	def unserialize ( self, s: str ) -> Any:
		"""See the class description for details."""
		if s is None: return None
		result = json.loads ( s )
		if result == "": return None
		return result



class ValueRuleABC ( ABC ):
	"""
	Abstract root class for KETL mapping rules.

	A rule is intended to map a single unit of data, such as a column value in a row or a field value
	in a JSON object. Rules are the components that data source mappers (see :class:`DataSourceMapperBase`)
	are built with, eg, :class:`ketl.tabmap.SparkDataFrameMapper` maps a Spark data frame by means of
	a set of triple rules.

	This is a simple scaffold, offering basic initialisation.

	Note on naming: we usually name abstract classes with the `-Base` suffix (eg, `DataSourceMapperBase`),
	here we make an exception, since 'rule base' would recall the knowledge bases of rule-based
	(expert) systems, which is a completely different thing.

	TODO: clarify null/empty behaviour, aggregating rules, interaction with serialisation.
	"""

	def __init__ ( self ):
		self._value_wrapper: Callable[ [Any], Any ] | None = None
	
	@abstractmethod
	def value ( self, *args, **kwargs ) -> Any|None:
		"""
		Abstract reference to the method that does the mapping job. This takes parameters from some source
		(eg, a row dictionary) and returns the mapped value.
		
		A subclass's override should set the actual signature as it wants. **However** it should include the `converter`
		parameter in the named arguments (last one is recommended), with None default and type :class:`ketl.ValueConverter`.

		If a converter is provided in a call, then the method must first do the mapping and then massage the
		mapped value through the converter's `serialize()` method as the last step before returning it. 
		A converter is needed for KETL components (eg, the Spark-based ones) that require string representations 
		of triples about property values, while other triple components (eg, :attr:`GraphTriple.ID_KEY` ) or triple types 
		(eg, node/edge :attr:`GraphProperty.TYPE_KEY` triples) don't require such serialisation.

		See also :meth:`with_value_wrapper`, which replaces the initial `value()` with new transformations.
		"""

	def with_value_wrapper ( self, value_wrapper: Callable[ [Any], Any ] ) -> "ValueRuleABC":
		"""
		Adds a value transformer to the initial :meth:`value` method (and chains it to an existing transformer).

		This is useful to add transformations to the mapped value, such as adding a prefix or suffix,
		setting defaults, ignoring invalid values (by returning None).

		This replaces the initial `value()` method with a new one that:
		- applies the original `value()` to the original input parameters, except the `converter` parameter, if present
		- then applies `value_wrapper` (possibly, after all previously added wrappers)`
		- Finally, if the `converter` was given to `value()`, it serialises the value coming from the above chain

		This allows to separate the extraction of a raw value from a source, the transformation(s) of the 
		raw value and the serialisation. Note that if your transformation needs to do something with the converter
		(but, why?!), you shouldn't use this method, rather, override `value()` in a subclass.

		See also helper wrappers in :mod:`ketl.helpers`.

		For convenience, this method follows a fluent style, ie, it returns the rule itself,
		so that you can chain its call to the class instantiation and to multiple wrapper definitions.
		"""
		if self._value_wrapper is not None:
			# We had setup a wrapper before, now we just need to chain
			old_wrapper = self._value_wrapper
			self._value_wrapper = lambda v: value_wrapper ( old_wrapper ( v ) )
			return self

		self._value_wrapper = value_wrapper
		# We now have a wrapper, change the old value() method to use it
		old_value = self.value
		def new_value ( *args, **kwargs ) -> Any|None:
			# Take out the converter parameter, if provided:
			converter = None
			if "converter" in kwargs:
				converter: ValueConverter = kwargs [ "converter" ]
				del kwargs [ "converter" ]

			# Then extract the value and pass it trough the wrappers chain, possibly apply the converter at the end
			result = self._value_wrapper ( old_value ( *args, **kwargs ) )
			if converter is not None: result = converter.serialize ( result )
			return result
		
		self.value = new_value	
		return self


class PropertyRuleMixin ( ABC ):
	"""
	Mixin for rules that map to :class:`ketl.GraphProperty` or :class:`ketl.GraphTriple`.

	The purpose of this is to mark a rule that owns the :attr:`property` attribute.
	"""

	def _init_property ( self, property: str ):
		"""
		Initialises the mixin. This must be called by subclasses (typically from their constructors),
		before using methods like `triple()`.
		"""
		self.property = property

	@abstractmethod
	def triple ( self, triple_id: str, *args, **kwargs ) -> GraphTriple|None:
		"""
		Placeholder to indicate the ability of a property rule to produce a triple from a
		node/relationship ID and possibly a value.

		Similarly to :meth:`ValueRuleABC.value`, this abstract signature has a generic list of parameter and 
		overrides should accept `converter:ValueConverter` as last parameter. 
		"""



class ConstantTripleRule ( ValueRuleABC, PropertyRuleMixin ):
	"""
	A :class:`ValueRuleABC` to add constant value properties to a knowledge graph.

	An example of where this is useful is when you are generating nodes or relationships all 
	having the same :py:attr:`ketl.GraphProperty.TYPE_KEY`.

	We manage constants through this rule, so that we can ensure the serialisation and pre-serialisation
	of configured Python data types (or custom types).

	## Attributes
	- `property`: The property key/name.
	- `constant_value`: The constant value to use to generate constant properties.
	- `spark_data_type`: see :class:`ValueRuleABC`.
	"""
	def __init__ (
		self,
		property: str,
		constant_value: Any
	):
		super().__init__ ()
		self._init_property ( property )
		self.constant_value = constant_value

	@override
	def triple ( self, triple_id: str, converter: ValueConverter = None ) -> GraphTriple | None:
		"""
		Does the mapping job, by building a :class:`ketl.GraphTriple` with the constant property/value.
		and the provided triple ID.

		The `converter` parameter is forwarded to the `value()` method. If the latter returns None
		(possibly, after serialisation), then None is returned here too. As said below, this shouldn't be
		a common case.
		"""
		v = self.value ( converter )
		if v is None: return None # TODO: does it make sense? Should it raise an error instead?
		return GraphTriple ( triple_id, self.property, v )

	@override
	def value ( self, converter: ValueConverter = None ) -> Any | None:
		"""
		Returns the constant value. Note that, given how `ValueRuleABC` deals with None and empty values,
		this returns empty strings unchanged.

		This method can turn an initial value into a serialised string when the `converter` parameter is provided.
		Usually, the data source mapper using this rule will decide to serialise or not, based on whether it's dealing with a 
		node/edge user property or a special key like type.

		When serialisation is applied, an empty string might end up returning None. Note that, while this is
		possible, it would be usually weird that a mapping configuration has a null or empty constant.
		"""
		if converter is not None: return converter.serialize ( self.constant_value )
		return self.constant_value


@dataclass ( frozen = True )
class SparkDataFrameTypes:
	"""
	Utility to manage Spark data at column level.

	For the moment, we only provide a way to cast columns to specific Spark data types, in case
	the automatic inference of the schema doesn't work.

	"""

	@dataclass ( frozen = True )
	class ColumnSpec:
		"""
		We use this despite we have just one thing to configure, because we might extend it.
		"""
		spark_type: DataType | None = None
		"""
		The Spark data type to cast the column to. If None, no casting is applied.
		This is used in :meth:`ketl.core.SparkDataFrameTypes.cast_df`
		"""

	column_specs: dict [ str, ColumnSpec ] = field ( default_factory = dict )

	def cast_df ( self, df: DataFrame ) -> DataFrame:
		"""
		Returns a new DF where the hereby-specified columns are casted to the requested types.

		If the DF doesn't contain one of the specified columns, there is no effect, so a single
		set could be used for multiple DFs.
		"""
		df_col_map = {}
		for col in df.columns:
			if not col in self.column_specs: continue
			col_spec = self.column_specs [ col ]
			if not col_spec.spark_type: continue
			spark_type = col_spec.spark_type
			df_col_map [ col ] = df [ col ].cast ( spark_type )
		
		if not df_col_map: return df
		return df.withColumns ( df_col_map )


D = TypeVar ( 'D' )

class DataSourceMapperBase ( ABC, Generic[D] ):
	"""
	Base class to define the essential elements of a data source mapper that maps a kind of data source 
	into some other type that represents a set of :class:`GraphTriple`. For instance, a CSV file or a JSON
	generator might be converted to a Spark or Pandas `DataFrame` of triples.

	## Attributes
	- `mapper_name`: a name for this mapper, used in logging and error messages. Defaults to the class name.
	"""

	def __init__ ( self ):
		self.mapper_name = self.__class__.__name__

	@abstractmethod
	def map ( self, *args, **kwargs ) -> D:
		"""
		The core method of a mapper: converts a data source to some data structure representing
		:class:`GraphTriple`(s).

		As for :class:`ValueRuleABC`, this method accepts any number of parameters, including
		0, for cases like the data source being a known (hardcoded) API. 
		"""


	def with_mapper_name ( self, mapper_name: str ) -> "SparkDataFrameMapperBase":
		"""
		Fluent style setter for the mapper name. This is used in logging and error messages.
		"""
		self.mapper_name = mapper_name
		return self
