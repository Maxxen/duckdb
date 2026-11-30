#include "core_functions/scalar/map_functions.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/function/scalar/nested_functions.hpp"

namespace duckdb {

// Reverse of map_from_entries
static void MapEntriesFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	auto count = args.size();

	const auto &map = args.data[0];
	if (map.GetType().id() == LogicalTypeId::SQLNULL) {
		ConstantVector::SetNull(result, count_t(count));
		return;
	}
	MapUtil::ReinterpretMap(result, map);
}

ScalarFunction MapEntriesFun::GetFunction() {
	auto key_type = TypePattern::VARIABLE("K");
	auto val_type = TypePattern::VARIABLE("V");
	auto map_type = TypePattern::MAP(key_type, val_type);
	auto row_type = TypePattern::STRUCT({{"key", key_type}, {"value", val_type}});

	ScalarFunction fun({}, TypePattern::LIST(row_type), MapEntriesFunction);
	fun.GetSignature().AddVariable("K").AddVariable("V").AddParameter("map", map_type);
	fun.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	return fun;
}

} // namespace duckdb
