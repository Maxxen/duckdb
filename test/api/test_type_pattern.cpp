#include "catch.hpp"
#include "test_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/pragma_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/type_pattern.hpp"
#include "duckdb/main/client_context.hpp"

using namespace duckdb;

TEST_CASE("Type names compare, hash and print", "[api][type_name]") {
	REQUIRE(TypePattern(LogicalType::INTEGER) == TypePattern(Identifier("integer")));
	REQUIRE(TypePattern(LogicalType::INTEGER) == TypePattern(Identifier("INT")));
	REQUIRE(TypePattern(LogicalType::INTEGER).Hash() == TypePattern(Identifier("INTEGER")).Hash());
	REQUIRE(TypePattern(LogicalType::INTEGER) != TypePattern(LogicalType::BIGINT));
	REQUIRE(TypePattern(LogicalType::INTEGER).IsBuiltinType(LogicalTypeId::INTEGER));
	REQUIRE(!TypePattern(Identifier("T")).IsBuiltinType(LogicalTypeId::INTEGER));
	REQUIRE(TypePattern(LogicalType::LIST(LogicalType::INTEGER)) ==
	        TypePattern(LogicalType::LIST(LogicalType::INTEGER)));
	REQUIRE(TypePattern(LogicalType::LIST(LogicalType::INTEGER)) !=
	        TypePattern(LogicalType::LIST(LogicalType::BIGINT)));
	REQUIRE(TypePattern(LogicalType::LIST(LogicalType::INTEGER)).Contains("INTEGER"));
	REQUIRE(!TypePattern(LogicalType::LIST(LogicalType::INTEGER)).Contains("BIGINT"));
	REQUIRE(TypePattern::LIST(TypePattern::VARIABLE("T")).ToString() == "T[]");
	REQUIRE(TypePattern(LogicalType::DECIMAL(18, 3)).ToString() == "DECIMAL(18,3)");
	REQUIRE(TypePattern::MAP(LogicalType::VARCHAR, TypePattern::VARIABLE("V")).ToString() == "MAP(VARCHAR, V)");
	REQUIRE(TypePattern(LogicalType::STRUCT({{"a", LogicalType::INTEGER}})).ToString() == "STRUCT(a INTEGER)");
}

TEST_CASE("The expansion of a pack is a node of its own that wraps a pattern", "[api][type_name]") {
	const auto pack = TypePattern::PACK("T");
	const auto named_pack = TypePattern::NAMED_PACK("KV");
	const auto variable = TypePattern::VARIABLE("T");
	// a name is a type name or an expansion
	REQUIRE(pack.GetKind() == TypePattern::Kind::EXPANSION);
	REQUIRE(named_pack.GetKind() == TypePattern::Kind::EXPANSION);
	REQUIRE(variable.GetKind() != TypePattern::Kind::EXPANSION);
	REQUIRE(TypePattern(LogicalType::INTEGER).GetKind() == TypePattern::Kind::TYPE);
	REQUIRE(TypePattern::LIST(pack).GetKind() == TypePattern::Kind::TYPE);
	REQUIRE(pack.Cast<TypePatternExpansion>().kind == TypePatternExpansion::ExpansionKind::POSITIONAL);
	REQUIRE(named_pack.Cast<TypePatternExpansion>().kind == TypePatternExpansion::ExpansionKind::NAMED);
	// the pack is referenced by its name inside the expansion: "*T" expands the pattern T
	REQUIRE(pack.Cast<TypePatternExpansion>().pattern == variable);
	REQUIRE(named_pack.Cast<TypePatternExpansion>().pattern == TypePattern::VARIABLE("KV"));
	REQUIRE(pack == TypePattern::EXPAND(variable));
	REQUIRE(named_pack == TypePattern::EXPAND_NAMED(TypePattern::VARIABLE("KV")));

	// an expansion is not a type name: it has no name and no arguments, and it is not a built-in type
	REQUIRE(pack.GetBuiltinType() == LogicalTypeId::INVALID);
	REQUIRE(!pack.IsBuiltinType(LogicalTypeId::INTEGER));
	REQUIRE(!TypePattern::EXPAND(LogicalType::INTEGER).IsBuiltinType(LogicalTypeId::INTEGER));
	// and a type name has no pattern

	// an expansion is written with its stars
	REQUIRE(pack.ToString() == "*T");
	REQUIRE(named_pack.ToString() == "**KV");
	REQUIRE(variable.ToString() == "T");
	const auto tuple = TypePattern::TUPLE({pack});
	const TypePattern structure(Identifier("STRUCT"), {named_pack});
	REQUIRE(tuple.ToString() == "TUPLE(*T)");
	REQUIRE(structure.ToString() == "STRUCT(**KV)");
	// at any depth, and next to what prints as before
	REQUIRE(TypePattern::LIST(tuple).ToString() == "TUPLE(*T)[]");
	REQUIRE(TypePattern::MAP(TypePattern::VARIABLE("U"), structure).ToString() == "MAP(U, STRUCT(**KV))");
	REQUIRE(TypePattern::TUPLE({variable}).ToString() == "TUPLE(T)");
	// around the pattern, if that is not a name by itself
	const auto lists = TypePattern::EXPAND(TypePattern::LIST(variable));
	REQUIRE(lists.ToString() == "*(T[])");
	REQUIRE(TypePattern::EXPAND_NAMED(TypePattern::LIST(TypePattern::VARIABLE("KV"))).ToString() == "**(KV[])");
	REQUIRE(TypePattern::EXPAND(TypePattern::MAP(LogicalType::VARCHAR, variable)).ToString() == "*(MAP(VARCHAR, T))");
	REQUIRE(TypePattern::EXPAND(pack).ToString() == "*(*T)");
	// which is another thing than a list of the expansion
	REQUIRE(TypePattern::LIST(pack).ToString() == "(*T)[]");
	REQUIRE(TypePattern::ARRAY(pack, 3).ToString() == "(*T)[3]");
	REQUIRE(TypePattern::TUPLE({lists}).ToString() == "TUPLE(*(T[]))");

	// identity: T, *T and **T are three things
	REQUIRE(pack == TypePattern::PACK("T"));
	REQUIRE(pack.Hash() == TypePattern::PACK("T").Hash());
	REQUIRE(pack != variable);
	REQUIRE(pack.Hash() != variable.Hash());
	REQUIRE(pack != TypePattern::NAMED_PACK("T"));
	REQUIRE(pack.Hash() != TypePattern::NAMED_PACK("T").Hash());
	REQUIRE(pack != TypePattern::PACK("U"));
	REQUIRE(tuple == TypePattern::TUPLE({TypePattern::PACK("T")}));
	REQUIRE(tuple != TypePattern::TUPLE({variable}));
	REQUIRE(tuple.Hash() != TypePattern::TUPLE({variable}).Hash());
	REQUIRE(tuple != TypePattern::TUPLE({TypePattern::NAMED_PACK("T")}));
	REQUIRE(tuple.Hash() != TypePattern::TUPLE({TypePattern::NAMED_PACK("T")}).Hash());
	// and so are "*(T[])", "(*T)[]" and "T[]"
	REQUIRE(lists == TypePattern::EXPAND(TypePattern::LIST(TypePattern::VARIABLE("T"))));
	REQUIRE(lists.Hash() == TypePattern::EXPAND(TypePattern::LIST(TypePattern::VARIABLE("T"))).Hash());
	REQUIRE(lists != TypePattern::LIST(pack));
	REQUIRE(lists.Hash() != TypePattern::LIST(pack).Hash());
	REQUIRE(lists != TypePattern::LIST(variable));
	REQUIRE(lists.Hash() != TypePattern::LIST(variable).Hash());
	REQUIRE(lists != TypePattern::EXPAND_NAMED(TypePattern::LIST(variable)));
	REQUIRE(lists != TypePattern::EXPAND(TypePattern::LIST(TypePattern::VARIABLE("U"))));
	// the name of a variable is unchanged by it
	REQUIRE(variable == TypePattern(Identifier("T")));
	REQUIRE(variable.Hash() == TypePattern(Identifier("T")).Hash());
	// what a name contains is looked for in the pattern of an expansion too
	REQUIRE(tuple.Contains("T"));
	REQUIRE(pack.Contains("T"));
	REQUIRE(lists.Contains("T"));
	REQUIRE(lists.Contains("LIST"));
	REQUIRE(!lists.Contains("U"));
	REQUIRE(TypePattern::TUPLE({lists}).Contains("T"));
}

TEST_CASE("A type binds by its name to itself", "[api][type_name]") {
	DuckDB db(nullptr);
	Connection con(db);
	con.BeginTransaction();
	auto &context = *con.context;

	auto types = LogicalType::AllTypes();
	types.push_back(LogicalType::SQLNULL);
	types.push_back(LogicalType::LAMBDA);
	types.push_back(LogicalType::TABLE);
	types.push_back(LogicalType::ANY);
	types.push_back(LogicalType::DECIMAL(18, 3));
	types.push_back(LogicalType::LIST(LogicalType::INTEGER));
	types.push_back(LogicalType::LIST(LogicalType::ANY));
	types.push_back(LogicalType::ARRAY(LogicalType::FLOAT, 3));
	types.push_back(LogicalType::MAP(LogicalType::VARCHAR, LogicalType::LIST(LogicalType::DOUBLE)));
	types.push_back(LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}}));
	types.push_back(LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::VARCHAR}}));
	types.push_back(LogicalType::JSON());
	types.push_back(LogicalType::VARIANT());
	types.push_back(LogicalType::GEOMETRY());
	for (auto &type : types) {
		if (!type.IsComplete() && type.id() != LogicalTypeId::ANY) {
			// a kind of type, e.g. a DECIMAL without width and scale, is not a type a signature declares
			continue;
		}
		INFO(type.ToString());
		TypePattern name(type);
		REQUIRE(name.ToString() == type.ToString());
		auto bound = FunctionBinder::BindTypeName(&context, name);
		REQUIRE(bound == type);
		REQUIRE(bound.GetAlias() == type.GetAlias());
		if (type.GetAlias().empty()) {
			// a built-in type also binds without a context
			REQUIRE(FunctionBinder::BindTypeName(nullptr, name) == type);
		}
	}
}

TEST_CASE("Every type a registered function declares binds", "[api][type_name]") {
	DuckDB db(nullptr);
	Connection con(db);
	con.BeginTransaction();
	auto &context = *con.context;

	vector<string> failures;
	idx_t parameter_count = 0;
	// a name that uses a variable of the signature is not a type until a call determines the variable
	std::function<bool(const FunctionSignature &, const TypePattern &)> uses_variable;
	uses_variable = [&](const FunctionSignature &signature, const TypePattern &name) {
		switch (name.GetKind()) {
		case TypePattern::Kind::EXPANSION:
			return uses_variable(signature, name.Cast<TypePatternExpansion>().pattern);
		case TypePattern::Kind::VARIABLE:
			return true;
		case TypePattern::Kind::LITERAL:
			return false;
		default:
			break;
		}
		auto &type = name.Cast<TypePatternType>();
		if (type.parts.empty()) {
			return signature.FindVariable(type.name) != nullptr;
		}
		for (auto &argument : type.parts) {
			if (uses_variable(signature, argument.second)) {
				return true;
			}
		}
		return false;
	};
	auto check_type = [&](const SimpleFunction &function, const TypePattern &name) {
		if (uses_variable(function.GetSignature(), name)) {
			return;
		}
		try {
			FunctionBinder::BindTypeName(&context, name);
		} catch (std::exception &ex) {
			failures.push_back(function.ToString() + ": " + name.ToString() + ": " + ErrorData(ex).RawMessage());
		}
	};
	auto check_functions = [&](const BaseFunctionSet &functions) {
		for (idx_t i = 0; i < functions.GetOverloadCount(); i++) {
			auto &function = functions.GetOverload(i);
			auto &signature = function.GetSignature();
			for (auto &param : signature.GetParameters()) {
				parameter_count++;
				check_type(function, param.GetTypeName());
			}
			if (signature.GetReturnType().IsType()) {
				check_type(function, signature.GetReturnType().GetTypeName());
			}
		}
	};

	for (auto &schema : Catalog::GetAllSchemas(context)) {
		schema.get().Scan(context, CatalogType::SCALAR_FUNCTION_ENTRY, [&](CatalogEntry &entry) {
			if (entry.type == CatalogType::SCALAR_FUNCTION_ENTRY) {
				check_functions(entry.Cast<ScalarFunctionCatalogEntry>().functions);
			} else if (entry.type == CatalogType::AGGREGATE_FUNCTION_ENTRY) {
				check_functions(entry.Cast<AggregateFunctionCatalogEntry>().functions);
			} else if (entry.type == CatalogType::WINDOW_FUNCTION_ENTRY) {
				check_functions(entry.Cast<WindowFunctionCatalogEntry>().functions);
			}
		});
		schema.get().Scan(context, CatalogType::TABLE_FUNCTION_ENTRY, [&](CatalogEntry &entry) {
			if (entry.type == CatalogType::TABLE_FUNCTION_ENTRY) {
				check_functions(entry.Cast<TableFunctionCatalogEntry>().functions);
			}
		});
		schema.get().Scan(context, CatalogType::PRAGMA_FUNCTION_ENTRY, [&](CatalogEntry &entry) {
			if (entry.type == CatalogType::PRAGMA_FUNCTION_ENTRY) {
				check_functions(entry.Cast<PragmaFunctionCatalogEntry>().functions);
			}
		});
	}
	INFO(StringUtil::Join(failures, "\n"));
	REQUIRE(parameter_count > 1000);
	REQUIRE(failures.empty());
}
