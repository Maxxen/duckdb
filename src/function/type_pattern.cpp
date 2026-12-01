#include "duckdb/function/type_pattern.hpp"

#include "duckdb/catalog/default/default_types.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/extension_type_info.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/types/geometry_crs.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/function/function.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/type_expression.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// TypePatternNode
//===--------------------------------------------------------------------===//
TypePatternNode::~TypePatternNode() {
}

static hash_t HashType(const Identifier &name, const child_list_t<TypePattern> &parts) {
	auto hash = name.Hash();
	for (auto &part : parts) {
		hash = CombineHash(hash, CombineHash(part.first.Hash(), part.second.Hash()));
	}
	return hash;
}

TypePatternType::TypePatternType(Identifier name_p, child_list_t<TypePattern> parts_p)
    : name(std::move(name_p)), parts(std::move(parts_p)), hash(HashType(name, parts)) {
}

//! A variable hashes as its name: the name by itself is the variable once a signature has resolved it
TypePatternVariable::TypePatternVariable(Identifier name_p, idx_t index_p)
    : name(std::move(name_p)), index(index_p), hash(name.Hash()) {
}

TypePatternLiteral::TypePatternLiteral(Literal literal_p) : literal(std::move(literal_p)), hash(literal.Hash()) {
}

//! The expansion of a pattern is another thing than the pattern, and than the pattern over the expansion: "*(T[])" is
//! neither "T[]" nor "(*T)[]"
TypePatternExpansion::TypePatternExpansion(ExpansionKind kind_p, vector<idx_t> packs_p, TypePattern pattern_p)
    : kind(kind_p), packs(std::move(packs_p)), pattern(std::move(pattern_p)),
      hash(CombineHash(duckdb::Hash(pattern.Hash()), duckdb::Hash(static_cast<uint8_t>(kind)))) {
}

static shared_ptr<const TypePatternNode> MakeType(Identifier name, child_list_t<TypePattern> parts) {
	return make_shared_ptr<const TypePatternType>(std::move(name), std::move(parts));
}

//===--------------------------------------------------------------------===//
// LogicalType -> TypePattern
//===--------------------------------------------------------------------===//
namespace {

//! The names of the built-in types, by type, and the types by their names. The names are shared, so that naming a
//! built-in type allocates nothing
struct BuiltinTypes {
	vector<shared_ptr<const TypePatternNode>> names;
	identifier_map_t<LogicalTypeId> ids;
};

const BuiltinTypes &GetBuiltinTypes() {
	static const auto builtin_types = [] {
		BuiltinTypes result;
		result.names.resize(NumericLimits<uint8_t>::Maximum() + 1);
		auto add = [&](LogicalTypeId id) {
			// the name the type prints as, if the catalog knows the type by it
			Identifier name(EnumUtil::ToString(id));
			auto builtin_name = TypeExpression::GetBuiltinTypeName(id);
			if (builtin_name && DefaultTypeGenerator::GetDefaultType(name) != id) {
				name = Identifier(builtin_name);
			}
			result.ids.emplace(name, id);
			result.names[static_cast<uint8_t>(id)] = MakeType(std::move(name), {});
		};
		for (auto &type : LogicalType::AllTypes()) {
			add(type.id());
		}
		for (auto id : {LogicalTypeId::SQLNULL, LogicalTypeId::ANY, LogicalTypeId::LAMBDA, LogicalTypeId::TABLE,
		                LogicalTypeId::TYPE}) {
			add(id);
		}
		return result;
	}();
	return builtin_types;
}

//! The shared name of a type that takes no arguments, nullptr if it is not a built-in one
shared_ptr<const TypePatternNode> BuiltinTypeName(LogicalTypeId id) {
	return GetBuiltinTypes().names[static_cast<uint8_t>(id)];
}

TypePattern LiteralOf(const Value &value) {
	// the literal the parser produces for the value, as a type expression holds it
	auto expression = ConstantExpression::FromValue(value);
	if (expression->GetExpressionClass() == ExpressionClass::CONSTANT) {
		return TypePattern(expression->Cast<ConstantExpression>().GetLiteral());
	}
	return TypePattern(Literal::String(value.ToString()));
}

shared_ptr<const TypePatternNode> NameOfType(const LogicalType &type) {
	child_list_t<TypePattern> parts;
	auto alias = type.GetAlias();
	if (!alias.empty()) {
		// a type that carries an alias is a type of the catalog under that name
		if (type.HasExtensionInfo()) {
			for (auto &modifier : type.GetExtensionInfo()->modifiers) {
				parts.emplace_back(Identifier(), LiteralOf(modifier.value));
			}
		}
		return MakeType(Identifier(alias), std::move(parts));
	}

	switch (type.id()) {
	case LogicalTypeId::DECIMAL:
		if (type.HasParameters()) {
			parts.emplace_back(Identifier(), TypePattern(Literal::Integer(DecimalType::GetWidth(type))));
			parts.emplace_back(Identifier(), TypePattern(Literal::Integer(DecimalType::GetScale(type))));
		}
		break;
	case LogicalTypeId::VARCHAR: {
		auto collation = StringType::GetCollation(type);
		if (!collation.empty()) {
			parts.emplace_back(Identifier("collation"), TypePattern(Literal::String(std::move(collation))));
		}
		break;
	}
	case LogicalTypeId::GEOMETRY:
		if (GeoType::HasCRS(type)) {
			parts.emplace_back(Identifier(), TypePattern(Literal::String(GeoType::GetCRS(type).GetDefinition())));
		}
		break;
	case LogicalTypeId::ENUM:
		if (type.HasParameters()) {
			for (idx_t i = 0; i < EnumType::GetSize(type); i++) {
				parts.emplace_back(Identifier(),
				                   TypePattern(Literal::String(EnumType::GetString(type, i).GetString())));
			}
		}
		break;
	case LogicalTypeId::LIST:
		if (type.HasParameters()) {
			parts.emplace_back(Identifier(), TypePattern(ListType::GetChildType(type)));
		}
		break;
	case LogicalTypeId::ARRAY:
		if (type.HasParameters()) {
			if (ArrayType::IsAnySize(type)) {
				throw InternalException("An array of any size has no name: declare its size as a value variable of "
				                        "the signature, e.g. foo<N: INTEGER>(x FLOAT[N])");
			}
			parts.emplace_back(Identifier(), TypePattern(ArrayType::GetChildType(type)));
			parts.emplace_back(Identifier(),
			                   TypePattern(Literal::Integer(NumericCast<int64_t>(ArrayType::GetSize(type)))));
		}
		break;
	case LogicalTypeId::STRUCT:
		if (type.HasParameters()) {
			for (auto &child : StructType::GetChildTypes(type)) {
				parts.emplace_back(child.first, TypePattern(child.second));
			}
		}
		break;
	case LogicalTypeId::TUPLE:
		if (type.HasParameters()) {
			for (auto &child : StructType::GetChildTypes(type)) {
				parts.emplace_back(Identifier(), TypePattern(child.second));
			}
		}
		break;
	case LogicalTypeId::MAP:
		if (type.HasParameters()) {
			parts.emplace_back(Identifier(), TypePattern(MapType::KeyType(type)));
			parts.emplace_back(Identifier(), TypePattern(MapType::ValueType(type)));
		}
		break;
	case LogicalTypeId::UNION:
		if (type.HasParameters()) {
			for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
				parts.emplace_back(UnionType::GetMemberName(type, i), TypePattern(UnionType::GetMemberType(type, i)));
			}
		}
		break;
	default:
		break;
	}
	auto builtin_name = BuiltinTypeName(type.id());
	if (!builtin_name) {
		// an ID that is not a type of the catalog is named by itself, and does not bind
		return MakeType(Identifier(EnumUtil::ToString(type.id())), std::move(parts));
	}
	if (parts.empty()) {
		return builtin_name;
	}
	return MakeType(static_cast<const TypePatternType &>(*builtin_name).name, std::move(parts));
}

//! A name without parts that is the name of a built-in type is that type's shared name
shared_ptr<const TypePatternNode> NameOfIdentifier(Identifier name) {
	auto builtin_type = DefaultTypeGenerator::GetDefaultType(name);
	auto builtin_name = builtin_type == LogicalTypeId::INVALID ? nullptr : BuiltinTypeName(builtin_type);
	if (builtin_name) {
		return builtin_name;
	}
	return MakeType(std::move(name), {});
}

shared_ptr<const TypePatternNode> NameWithParts(Identifier name, child_list_t<TypePattern> parts) {
	if (parts.empty()) {
		return NameOfIdentifier(std::move(name));
	}
	return MakeType(std::move(name), std::move(parts));
}

child_list_t<TypePattern> Unlabelled(vector<TypePattern> patterns) {
	child_list_t<TypePattern> parts;
	for (auto &pattern : patterns) {
		parts.emplace_back(Identifier(), std::move(pattern));
	}
	return parts;
}

} // namespace

//===--------------------------------------------------------------------===//
// TypePattern
//===--------------------------------------------------------------------===//
TypePattern::TypePattern(shared_ptr<const TypePatternNode> node_p) : node(std::move(node_p)) {
}

TypePattern::TypePattern(Identifier name) : node(NameOfIdentifier(std::move(name))) {
}

TypePattern::TypePattern(Identifier name, vector<TypePattern> parts)
    : node(NameWithParts(std::move(name), Unlabelled(std::move(parts)))) {
}

TypePattern::TypePattern(const LogicalType &type) : node(NameOfType(type)) {
}

TypePattern::TypePattern(LogicalTypeId type_id) : TypePattern(LogicalType(type_id)) {
}

TypePattern::TypePattern(Literal literal) : node(make_shared_ptr<const TypePatternLiteral>(std::move(literal))) {
}

TypePattern TypePattern::LABELLED(Identifier name, child_list_t<TypePattern> parts) {
	// As the parameters of a function: the parts that are taken by position come before the ones taken by label
	bool has_label = false;
	for (auto &part : parts) {
		const bool is_expansion = part.second.GetKind() == Kind::EXPANSION;
		if (has_label && part.first.empty() && !is_expansion) {
			throw InternalException("A part without a label follows a labelled part in the type pattern of %s",
			                        name.GetIdentifierName());
		}
		has_label = has_label || !part.first.empty();
	}
	return TypePattern(NameWithParts(std::move(name), std::move(parts)));
}

TypePattern TypePattern::VARIABLE(const string &name) {
	return TypePattern(Identifier(name));
}

TypePattern TypePattern::PACK(const string &name) {
	return EXPAND(VARIABLE(name));
}

TypePattern TypePattern::NAMED_PACK(const string &name) {
	return EXPAND_NAMED(VARIABLE(name));
}

TypePattern TypePattern::EXPAND(TypePattern pattern) {
	return TypePattern(make_shared_ptr<const TypePatternExpansion>(TypePatternExpansion::ExpansionKind::POSITIONAL,
	                                                               vector<idx_t>(), std::move(pattern)));
}

TypePattern TypePattern::EXPAND_NAMED(TypePattern pattern) {
	return TypePattern(make_shared_ptr<const TypePatternExpansion>(TypePatternExpansion::ExpansionKind::NAMED,
	                                                               vector<idx_t>(), std::move(pattern)));
}

TypePattern TypePattern::LIST(TypePattern child) {
	return TypePattern(Identifier("LIST"), {std::move(child)});
}

TypePattern TypePattern::ARRAY(TypePattern child, TypePattern size) {
	return TypePattern(Identifier("ARRAY"), {std::move(child), std::move(size)});
}

TypePattern TypePattern::ARRAY(TypePattern child, idx_t size) {
	return TypePattern(Identifier("ARRAY"),
	                   {std::move(child), TypePattern(Literal::Integer(NumericCast<int64_t>(size)))});
}

TypePattern TypePattern::MAP(TypePattern key, TypePattern value) {
	return TypePattern(Identifier("MAP"), {std::move(key), std::move(value)});
}

TypePattern TypePattern::DECIMAL(TypePattern width, TypePattern scale) {
	return TypePattern(Identifier("DECIMAL"), {std::move(width), std::move(scale)});
}

TypePattern TypePattern::STRUCT(vector<pair<string, TypePattern>> children) {
	child_list_t<TypePattern> parts;
	for (auto &child : children) {
		parts.emplace_back(Identifier(child.first), std::move(child.second));
	}
	return LABELLED(Identifier("STRUCT"), std::move(parts));
}

TypePattern TypePattern::TUPLE(vector<TypePattern> children) {
	return TypePattern(Identifier("TUPLE"), std::move(children));
}

LogicalTypeId TypePatternType::GetBuiltinType() const {
	if (!parts.empty()) {
		return LogicalTypeId::INVALID;
	}
	// TODO: this is a lookup for every call, keep it with the name
	auto &ids = GetBuiltinTypes().ids;
	const auto entry = ids.find(name);
	return entry == ids.end() ? LogicalTypeId::INVALID : entry->second;
}

LogicalTypeId TypePattern::GetBuiltinType() const {
	return GetKind() == Kind::TYPE ? Cast<TypePatternType>().GetBuiltinType() : LogicalTypeId::INVALID;
}

bool TypePattern::Contains(const Identifier &name) const {
	switch (GetKind()) {
	case Kind::EXPANSION:
		return Cast<TypePatternExpansion>().pattern.Contains(name);
	case Kind::VARIABLE:
		return Cast<TypePatternVariable>().name == name;
	case Kind::TYPE: {
		auto &type = Cast<TypePatternType>();
		if (type.name == name) {
			return true;
		}
		for (auto &part : type.parts) {
			if (part.second.Contains(name)) {
				return true;
			}
		}
		return false;
	}
	default:
		return false;
	}
}

//! The packs a resolved pattern uses, outside of an expansion of its own
static void CollectPacks(const TypePattern &pattern, const vector<TypeVariable> &variables, vector<idx_t> &packs) {
	switch (pattern.GetKind()) {
	case TypePattern::Kind::VARIABLE: {
		const auto index = pattern.Cast<TypePatternVariable>().index;
		if (variables[index].IsPack() && std::find(packs.begin(), packs.end(), index) == packs.end()) {
			packs.push_back(index);
		}
		break;
	}
	case TypePattern::Kind::TYPE:
		for (auto &part : pattern.Cast<TypePatternType>().parts) {
			CollectPacks(part.second, variables, packs);
		}
		break;
	default:
		break;
	}
}

TypePattern TypePattern::Resolve(const vector<TypeVariable> &variables) const {
	if (variables.empty()) {
		return *this;
	}
	switch (GetKind()) {
	case Kind::EXPANSION: {
		auto &expansion = Cast<TypePatternExpansion>();
		auto pattern = expansion.pattern.Resolve(variables);
		vector<idx_t> packs;
		CollectPacks(pattern, variables, packs);
		return TypePattern(
		    make_shared_ptr<const TypePatternExpansion>(expansion.kind, std::move(packs), std::move(pattern)));
	}
	case Kind::TYPE: {
		auto &type = Cast<TypePatternType>();
		if (type.parts.empty()) {
			// A name by itself is a variable if the signature declares it: none is named like a built-in type
			for (idx_t i = 0; type.GetBuiltinType() == LogicalTypeId::INVALID && i < variables.size(); i++) {
				if (variables[i].GetName() == type.name) {
					return TypePattern(make_shared_ptr<const TypePatternVariable>(type.name, i));
				}
			}
			return *this;
		}
		child_list_t<TypePattern> parts;
		for (auto &part : type.parts) {
			parts.emplace_back(part.first, part.second.Resolve(variables));
		}
		return TypePattern(MakeType(type.name, std::move(parts)));
	}
	default:
		return *this;
	}
}

hash_t TypePattern::Hash() const {
	return node->GetHash();
}

//! The name of a type by itself or of a variable, nullptr for any other pattern
static optional_ptr<const Identifier> BareName(const TypePattern &pattern) {
	if (pattern.GetKind() == TypePattern::Kind::VARIABLE) {
		return &pattern.Cast<TypePatternVariable>().name;
	}
	if (pattern.GetKind() == TypePattern::Kind::TYPE && pattern.Cast<TypePatternType>().parts.empty()) {
		return &pattern.Cast<TypePatternType>().name;
	}
	return nullptr;
}

bool TypePattern::operator==(const TypePattern &other) const {
	if (node == other.node) {
		return true;
	}
	if (Hash() != other.Hash()) {
		return false;
	}
	if (GetKind() != other.GetKind()) {
		// A variable is its name: the name by itself is the variable once a signature has resolved it
		auto name = BareName(*this);
		auto other_name = BareName(other);
		return name && other_name && *name == *other_name;
	}
	switch (GetKind()) {
	case Kind::EXPANSION: {
		auto &expansion = Cast<TypePatternExpansion>();
		auto &other_expansion = other.Cast<TypePatternExpansion>();
		return expansion.kind == other_expansion.kind && expansion.pattern == other_expansion.pattern;
	}
	case Kind::LITERAL:
		return Cast<TypePatternLiteral>().literal == other.Cast<TypePatternLiteral>().literal;
	case Kind::VARIABLE:
		return Cast<TypePatternVariable>().name == other.Cast<TypePatternVariable>().name;
	default:
		break;
	}
	auto &type = Cast<TypePatternType>();
	auto &other_type = other.Cast<TypePatternType>();
	if (type.name != other_type.name || type.parts.size() != other_type.parts.size()) {
		return false;
	}
	for (idx_t i = 0; i < type.parts.size(); i++) {
		if (type.parts[i].first != other_type.parts[i].first || type.parts[i].second != other_type.parts[i].second) {
			return false;
		}
	}
	return true;
}

bool TypePattern::operator!=(const TypePattern &other) const {
	return !(*this == other);
}

string TypePattern::ToString() const {
	switch (GetKind()) {
	case Kind::EXPANSION: {
		// written with its stars - around the pattern, unless that is a name by itself
		auto &expansion = Cast<TypePatternExpansion>();
		string stars = expansion.kind == TypePatternExpansion::ExpansionKind::NAMED ? "**" : "*";
		auto pattern = expansion.pattern.ToString();
		return BareName(expansion.pattern) ? stars + pattern : stars + "(" + pattern + ")";
	}
	case Kind::LITERAL:
		return Cast<TypePatternLiteral>().literal.ToString();
	case Kind::VARIABLE:
		return Cast<TypePatternVariable>().name.GetIdentifierName();
	default:
		break;
	}
	auto &type = Cast<TypePatternType>();
	auto &name = type.name;
	auto &parts = type.parts;
	if (parts.empty()) {
		const auto builtin_type = type.GetBuiltinType();
		if (builtin_type != LogicalTypeId::INVALID) {
			// a built-in type prints as the type does
			return LogicalType(builtin_type).ToString();
		}
		return name.GetIdentifierName();
	}
	// LIST and ARRAY are written as a suffix of their element - in parentheses if the element is an expansion, which
	// the suffix is not part of
	const bool is_list = name == "LIST" && parts.size() == 1;
	if (is_list || (name == "ARRAY" && parts.size() == 2)) {
		auto element = parts[0].second.ToString();
		if (parts[0].second.GetKind() == Kind::EXPANSION) {
			element = "(" + element + ")";
		}
		return is_list ? element + "[]" : element + "[" + parts[1].second.ToString() + "]";
	}
	// a DECIMAL is written without a space, as the type prints
	auto separator = name == "DECIMAL" ? "," : ", ";
	string result = name.GetIdentifierName() + "(";
	for (idx_t i = 0; i < parts.size(); i++) {
		if (i > 0) {
			result += separator;
		}
		auto &label = parts[i].first;
		if (!label.empty()) {
			result += SQLIdentifier(label) + " ";
		}
		result += parts[i].second.ToString();
	}
	return result + ")";
}

} // namespace duckdb
