#include "duckdb/function/function.hpp"

#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/built_in_functions.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/scalar/string_functions.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/planner/collation_binding.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/default/default_types.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_scalar_function_info.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/common/types/decimal.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Reading a type pattern
//===--------------------------------------------------------------------===//
static bool IsExpansion(const TypePattern &pattern) {
	return pattern.GetKind() == TypePattern::Kind::EXPANSION;
}

static bool IsLiteral(const TypePattern &pattern) {
	return pattern.GetKind() == TypePattern::Kind::LITERAL;
}

//! The pattern an expansion stands for once for every member of its packs
static const TypePattern &ExpandedPattern(const TypePattern &expansion) {
	return expansion.Cast<TypePatternExpansion>().pattern;
}

//! The parts of a type - none for a name by itself, or for any other pattern
static const child_list_t<TypePattern> &PartsOf(const TypePattern &pattern) {
	static const child_list_t<TypePattern> NO_PARTS;
	return pattern.GetKind() == TypePattern::Kind::TYPE ? pattern.Cast<TypePatternType>().parts : NO_PARTS;
}

static bool HasParts(const TypePattern &pattern) {
	return !PartsOf(pattern).empty();
}

//! The name of a type or of a variable
static const Identifier &NameOf(const TypePattern &pattern) {
	switch (pattern.GetKind()) {
	case TypePattern::Kind::TYPE:
		return pattern.Cast<TypePatternType>().name;
	case TypePattern::Kind::VARIABLE:
		return pattern.Cast<TypePatternVariable>().name;
	default:
		throw InternalException("'%s' is not a type name: it has no name", pattern.ToString());
	}
}

TypedKwarg::TypedKwarg(Identifier name_p, TypePattern type_p) : name(std::move(name_p)), type(std::move(type_p)) {
}

bool TypedKwarg::operator==(const TypedKwarg &other) const {
	return name == other.name && aliases == other.aliases && type == other.type;
}

bool TypedKwarg::operator!=(const TypedKwarg &other) const {
	return !(*this == other);
}

string TypedKwarg::ToString() const {
	return StringUtil::Format("%s %s", SQLIdentifier(name), type.ToString());
}

TypedKwargs &TypedKwargs::Add(Identifier name, LogicalType type) {
	options.emplace_back(std::move(name), TypePattern(type));
	return *this;
}

TypedKwargs &TypedKwargs::Alias(Identifier alias) {
	if (options.empty()) {
		throw InternalException("TypedKwargs::Alias called before any option was added");
	}
	options.back().aliases.push_back(std::move(alias));
	return *this;
}

TypedKwargs TypedKwargs::Merge(const TypedKwargs &other) const {
	auto result = *this;
	result.options.insert(result.options.end(), other.options.begin(), other.options.end());
	return result;
}

optional_ptr<const TypedKwarg> TypedKwargs::Find(const Identifier &name) const {
	// names are matched case-insensitively, like parameter names
	for (auto &option : options) {
		if (option.name == name) {
			return option;
		}
		for (auto &alias : option.aliases) {
			if (alias == name) {
				return option;
			}
		}
	}
	return nullptr;
}

const vector<TypedKwarg> &TypedKwargs::GetOptions() const {
	return options;
}

void TypedKwargs::Verify() const {
	identifier_set_t names;
	for (auto &option : options) {
		if (!names.insert(option.name).second) {
			throw InvalidInputException("Duplicate option name: %s", option.name);
		}
		for (auto &alias : option.aliases) {
			if (!names.insert(alias).second) {
				throw InvalidInputException("Duplicate option name: %s", alias);
			}
		}
	}
}

vector<Identifier> TypedKwargs::GetNames() const {
	vector<Identifier> result;
	for (auto &option : options) {
		result.push_back(option.name);
		for (auto &alias : option.aliases) {
			result.push_back(alias);
		}
	}
	return result;
}

bool TypedKwargs::operator==(const TypedKwargs &other) const {
	return options == other.options;
}

bool TypedKwargs::operator!=(const TypedKwargs &other) const {
	return !(*this == other);
}

hash_t TypedKwargs::Hash() const {
	hash_t hash = duckdb::Hash(options.size());
	for (auto &option : options) {
		hash = CombineHash(hash, IdentifierHashFunction()(option.name));
		hash = CombineHash(hash, option.type.Hash());
	}
	return hash;
}

bool FunctionProperties::operator==(const FunctionProperties &rhs) const {
	return stability == rhs.stability && null_handling == rhs.null_handling && errors == rhs.errors &&
	       collation_handling == rhs.collation_handling && capture_argument_aliases == rhs.capture_argument_aliases &&
	       requires_expression_names == rhs.requires_expression_names &&
	       requires_ordered_execution == rhs.requires_ordered_execution && GenericPropertiesEqual(rhs);
}

bool FunctionProperties::GenericPropertiesEqual(const FunctionProperties &rhs) const {
	if (generic_properties.size() != rhs.generic_properties.size()) {
		return false;
	}
	for (auto &entry : generic_properties) {
		auto other = rhs.GetProperty(entry.first);
		if (!other || !Value::NotDistinctFrom(entry.second, *other)) {
			return false;
		}
	}
	return true;
}

void FunctionProperties::SetProperty(const string &name, Value value) {
	generic_properties[name] = std::move(value);
}

optional_ptr<const Value> FunctionProperties::GetProperty(const string &name) const {
	auto entry = generic_properties.find(name);
	if (entry == generic_properties.end()) {
		return nullptr;
	}
	return &entry->second;
}

bool FunctionProperties::GetBooleanProperty(const string &name) const {
	auto value = GetProperty(name);
	// only a BOOLEAN value is a flag - anything else reads as false rather than failing every lookup
	if (!value || value->IsNull() || value->type().id() != LogicalTypeId::BOOLEAN) {
		return false;
	}
	return BooleanValue::Get(*value);
}

bool FunctionProperties::operator!=(const FunctionProperties &rhs) const {
	return !(*this == rhs);
}

FunctionData::~FunctionData() {
}

bool FunctionData::Equals(const FunctionData *left, const FunctionData *right) {
	if (left == right) {
		return true;
	}
	if (!left || !right) {
		return false;
	}
	return left->Equals(*right);
}

TableFunctionData::~TableFunctionData() {
}

unique_ptr<FunctionData> TableFunctionData::Copy() const {
	throw InternalException("Copy not supported for TableFunctionData");
}

bool TableFunctionData::Equals(const FunctionData &other) const {
	return false;
}

bool FunctionData::SupportStatementCache() const {
	return true;
}

bool FunctionData::IsIdentifiedByCall() const {
	return false;
}

Function::Function(Identifier name_p) : name(std::move(name_p)) {
}
Function::~Function() {
}

SimpleFunction::SimpleFunction(Identifier name_p, FunctionSignature signature_p)
    : Function(std::move(name_p)), signature(std::move(signature_p)) {
}

SimpleFunction::SimpleFunction(Identifier name_p, vector<LogicalType> arguments_p, ReturnType return_type,
                               LogicalType varargs_p)
    : Function(std::move(name_p)), signature(std::move(arguments_p), std::move(return_type)) {
	if (varargs_p.id() != LogicalTypeId::INVALID) {
		signature.AddArgs("args", varargs_p).AddKwargs("kwargs", std::move(varargs_p));
	}
}

SimpleFunction::~SimpleFunction() {
}

static bool RequiresCatalogAndSchemaNamePrefix(const Identifier &catalog_name, const Identifier &schema_name) {
	return !catalog_name.empty() && catalog_name != Identifier::SystemCatalog() && !schema_name.empty() &&
	       schema_name != Identifier::DefaultSchema();
}

string FunctionParameter::ToString() const {
	auto type_string = type.ToString();
	if (!named) {
		return type_string;
	}
	if (kind == FunctionParameterKind::VAR_POSITIONAL) {
		return StringUtil::Format("*%s %s", SQLIdentifier(name), type_string);
	}
	if (kind == FunctionParameterKind::VAR_KEYWORD) {
		return StringUtil::Format("**%s %s", SQLIdentifier(name), type_string);
	}
	if (default_value) {
		return StringUtil::Format("%s %s := %s", SQLIdentifier(name), type_string, default_value->ToString());
	}
	return StringUtil::Format("%s %s", SQLIdentifier(name), type_string);
}

// signatures are copied and moved freely - keep the move cheap
static_assert(std::is_nothrow_move_constructible<FunctionSignature>::value, "FunctionSignature must stay movable");
static_assert(std::is_nothrow_move_assignable<FunctionSignature>::value, "FunctionSignature must stay movable");

auto FunctionSignature::AddTypedKwargs(Identifier name, TypedKwargs schema) -> FunctionSignature & {
	typed_kwargs = make_shared_ptr<TypedKwargs>(std::move(schema));
	return AddKwargs(std::move(name), LogicalType::ANY);
}

auto FunctionSignature::WithTypedKwargs(Identifier name, const std::function<void(TypedKwargs &)> &configure)
    -> FunctionSignature & {
	TypedKwargs schema;
	configure(schema);
	return AddTypedKwargs(std::move(name), std::move(schema));
}

auto FunctionSignature::ExtendTypedKwargs(const std::function<void(TypedKwargs &)> &configure) -> FunctionSignature & {
	if (!typed_kwargs) {
		throw InternalException("ExtendTypedKwargs called on a signature without typed \"**kwargs\"");
	}
	if (typed_kwargs.use_count() > 1) {
		// other signatures copied from this one share its schema - extend a copy of it
		typed_kwargs = make_shared_ptr<TypedKwargs>(*typed_kwargs);
	}
	configure(*typed_kwargs);
	return *this;
}

//! A use of the variable that is written as the variable is declared
static TypePattern DeclaredUse(const TypeVariable &variable) {
	switch (variable.GetMultiplicity()) {
	case TypeVariable::Multiplicity::POSITIONAL_PACK:
		return TypePattern::PACK(variable.GetName().GetIdentifierName());
	case TypeVariable::Multiplicity::NAMED_PACK:
		return TypePattern::NAMED_PACK(variable.GetName().GetIdentifierName());
	default:
		return TypePattern::VARIABLE(variable.GetName().GetIdentifierName());
	}
}

string TypeVariable::ToString() const {
	// a pack is declared with the stars it is used with
	auto declared = DeclaredUse(*this).ToString();
	switch (kind) {
	case Kind::INTEGER:
		declared += ": INTEGER";
		break;
	case Kind::STRING:
		declared += ": STRING";
		break;
	default:
		break;
	}
	if (!default_value) {
		return declared;
	}
	if (IsValue()) {
		return declared + " = " + default_value->ToString();
	}
	return declared + " = " + TypeValue::GetType(*default_value).ToString();
}

//! Whether two variables have the same default, or both have none
static bool IsSameDefault(const TypeVariable &left, const TypeVariable &right) {
	auto &left_default = left.GetDefault();
	auto &right_default = right.GetDefault();
	if (!left_default || !right_default) {
		return !left_default && !right_default;
	}
	if (left.IsValue() != right.IsValue()) {
		return false;
	}
	if (left.IsValue()) {
		return Value::NotDistinctFrom(*left_default, *right_default);
	}
	return TypeValue::GetType(*left_default) == TypeValue::GetType(*right_default);
}

bool TypeVariable::operator==(const TypeVariable &other) const {
	return name == other.name && kind == other.kind && multiplicity == other.multiplicity &&
	       IsSameDefault(*this, other);
}

bool TypeVariable::operator!=(const TypeVariable &other) const {
	return !(*this == other);
}

string TypeConstraint::ToString() const {
	return variable.GetIdentifierName() + " IS " + EnumUtil::ToString(kind);
}

bool TypeConstraint::operator==(const TypeConstraint &other) const {
	return variable == other.variable && kind == other.kind;
}

bool TypeConstraint::operator!=(const TypeConstraint &other) const {
	return !(*this == other);
}

optional_ptr<const TypeVariable> FunctionSignature::FindVariable(const Identifier &name) const {
	for (auto &variable : variables) {
		if (variable.GetName() == name) {
			return &variable;
		}
	}
	return nullptr;
}

LogicalTypeId FunctionSignature::GetConstraint(const Identifier &variable) const {
	for (auto &constraint : constraints) {
		if (constraint.GetVariable() == variable) {
			return constraint.GetKind();
		}
	}
	return LogicalTypeId::INVALID;
}

FunctionSignature &FunctionSignature::DeclareVariable(Identifier name, TypeVariable::Kind kind,
                                                      TypeVariable::Multiplicity multiplicity) {
	const bool is_any = name == NameOf(TypePattern(LogicalTypeId::ANY));
	if (is_any || DefaultTypeGenerator::GetDefaultType(name) != LogicalTypeId::INVALID) {
		// a type name is then either a variable or a type, whatever a site looks it up as first
		throw InvalidInputException("Variable %s is named like a built-in type", name.GetIdentifierName());
	}
	auto variable = FindVariable(name);
	if (variable && (variable->GetKind() != kind || variable->GetMultiplicity() != multiplicity)) {
		throw InternalException("Variable %s is declared twice, as different kinds of variable",
		                        name.GetIdentifierName());
	}
	if (!variable) {
		variables.emplace_back(std::move(name), kind, multiplicity);
		ResolveTypes();
	}
	return *this;
}

FunctionSignature &FunctionSignature::AddVariable(Identifier name, TypeVariable::Kind kind) {
	return DeclareVariable(std::move(name), kind, TypeVariable::Multiplicity::SINGLE);
}

FunctionSignature &FunctionSignature::AddPack(Identifier name) {
	return DeclareVariable(std::move(name), TypeVariable::Kind::TYPE, TypeVariable::Multiplicity::POSITIONAL_PACK);
}

FunctionSignature &FunctionSignature::AddNamedPack(Identifier name) {
	return DeclareVariable(std::move(name), TypeVariable::Kind::TYPE, TypeVariable::Multiplicity::NAMED_PACK);
}

//! The variable of a signature that is given a default: a pack has none
static TypeVariable &GetVariableForDefault(vector<TypeVariable> &variables, const Identifier &name) {
	for (auto &variable : variables) {
		if (variable.GetName() != name) {
			continue;
		}
		if (variable.IsPack()) {
			throw InternalException("Pack %s cannot have a default", name.GetIdentifierName());
		}
		return variable;
	}
	throw InternalException("The signature declares no variable %s", name.GetIdentifierName());
}

FunctionSignature &FunctionSignature::SetVariableDefault(const Identifier &name, LogicalType type) {
	auto &variable = GetVariableForDefault(variables, name);
	if (variable.IsValue()) {
		throw InternalException("Variable %s stands for a value: its default is no type", name.GetIdentifierName());
	}
	variable.default_value = Value::TYPE(type);
	return *this;
}

FunctionSignature &FunctionSignature::SetVariableDefault(const Identifier &name, Value value) {
	auto &variable = GetVariableForDefault(variables, name);
	if (!variable.IsValue() || value.IsNull()) {
		throw InternalException("The default of variable %s has to be a value", name.GetIdentifierName());
	}
	variable.default_value = std::move(value);
	return *this;
}

//! The types of a signature hold the variables it declares by their index: a name of a type that is declared as a
//! variable is that variable, whether it is declared before or after the type is
void FunctionSignature::ResolveTypes() {
	for (auto &parameter : parameters) {
		parameter.type = parameter.type.Resolve(variables);
	}
	if (return_type.type) {
		return_type.type = return_type.type->Resolve(variables);
	}
}

FunctionSignature &FunctionSignature::AddConstraint(Identifier variable, LogicalTypeId kind) {
	auto declared = FindVariable(variable);
	if (!declared || declared->IsValue() || declared->IsPack()) {
		throw InternalException("Constraint on %s, which is not a type variable of the signature",
		                        variable.GetIdentifierName());
	}
	auto constraint = GetConstraint(variable);
	if (constraint == kind) {
		return *this;
	}
	if (constraint != LogicalTypeId::INVALID) {
		throw InternalException("Type variable %s is constrained to %s and to %s", variable.GetIdentifierName(),
		                        EnumUtil::ToString(constraint), EnumUtil::ToString(kind));
	}
	constraints.emplace_back(std::move(variable), kind);
	return *this;
}

bool FunctionSignature::AcceptsAnyType(const TypePattern &type) const {
	if (IsExpansion(type)) {
		// every argument is passed as the pattern
		return AcceptsAnyType(ExpandedPattern(type));
	}
	if (type.IsBuiltinType(LogicalTypeId::ANY)) {
		return true;
	}
	if (HasParts(type)) {
		return false;
	}
	auto variable = FindVariable(NameOf(type));
	return variable && !variable->IsValue() && GetConstraint(NameOf(type)) == LogicalTypeId::INVALID;
}

//! Whether a type name uses a variable of the signature, or ANY
static bool UsesVariable(const FunctionSignature &signature, const TypePattern &type) {
	if (IsExpansion(type)) {
		return UsesVariable(signature, ExpandedPattern(type));
	}
	if (type.IsBuiltinType(LogicalTypeId::ANY)) {
		return true;
	}
	if (!HasParts(type)) {
		return signature.FindVariable(NameOf(type)) != nullptr;
	}
	for (auto &argument : PartsOf(type)) {
		if (!IsLiteral(argument.second) && UsesVariable(signature, argument.second)) {
			return true;
		}
	}
	return false;
}

//! Whether a type uses ANY, and whether it uses a type variable of the signature
static void FindAnyAndTypeVariable(const FunctionSignature &signature, const TypePattern &type, bool &uses_any,
                                   bool &uses_type_variable) {
	if (IsExpansion(type)) {
		FindAnyAndTypeVariable(signature, ExpandedPattern(type), uses_any, uses_type_variable);
		return;
	}
	if (!HasParts(type)) {
		auto variable = signature.FindVariable(NameOf(type));
		uses_any = uses_any || type.IsBuiltinType(LogicalTypeId::ANY);
		uses_type_variable = uses_type_variable || (variable && !variable->IsValue());
		return;
	}
	for (auto &argument : PartsOf(type)) {
		if (!IsLiteral(argument.second)) {
			FindAnyAndTypeVariable(signature, argument.second, uses_any, uses_type_variable);
		}
	}
}

bool FunctionSignature::HasCompleteReturnType() const {
	return return_type.IsType() && !UsesVariable(*this, return_type.GetTypeName());
}

bool FunctionSignature::HasDeterminedReturnType() const {
	if (!return_type.IsType()) {
		return false;
	}
	auto &type = return_type.GetTypeName();
	for (auto &variable : variables) {
		if (!variable.IsPack() && type.Contains(variable.GetName())) {
			return false;
		}
	}
	// what is left uses no variable but packs: it is complete if it uses no ANY either
	bool uses_any = false;
	bool uses_type_variable = false;
	FindAnyAndTypeVariable(*this, type, uses_any, uses_type_variable);
	return !uses_any;
}

//! The constraints a signature declares on the type variables a type uses
static void CollectConstraints(const FunctionSignature &signature, const TypePattern &type,
                               vector<LogicalTypeId> &constraints) {
	if (IsExpansion(type)) {
		CollectConstraints(signature, ExpandedPattern(type), constraints);
		return;
	}
	if (!HasParts(type)) {
		auto variable = signature.FindVariable(NameOf(type));
		if (variable) {
			constraints.push_back(signature.GetConstraint(NameOf(type)));
		}
		return;
	}
	for (auto &argument : PartsOf(type)) {
		if (!IsLiteral(argument.second)) {
			CollectConstraints(signature, argument.second, constraints);
		}
	}
}

bool FunctionSignature::IsSameType(const TypePattern &type, const FunctionSignature &other,
                                   const TypePattern &other_type) const {
	if (type != other_type) {
		return false;
	}
	// the same name, so the same type unless the variables it uses are constrained differently
	vector<LogicalTypeId> constraints;
	vector<LogicalTypeId> other_constraints;
	CollectConstraints(*this, type, constraints);
	CollectConstraints(other, other_type, other_constraints);
	return constraints == other_constraints;
}

string FunctionSignature::ToString() const {
	vector<string> params;
	params.reserve(parameters.size());
	// A keyword-only parameter that no "*args" precedes closes the positional parameters by itself, which Python
	// spells as a bare "*" in that position; a "/" likewise closes the positional-only parameters. It says that the
	// names before it cannot be used, so it is left out when none of them is shown (see FunctionParameter::Unnamed)
	const auto positional_only_count = GetPositionalOnlyParameterCount();
	bool close_positional_only = false;
	for (idx_t i = 0; i < positional_only_count; i++) {
		close_positional_only = close_positional_only || parameters[i].IsNamed();
	}
	auto needs_separator = !GetArgs();
	for (idx_t i = 0; i < parameters.size(); i++) {
		auto &param = parameters[i];
		if (i == positional_only_count && close_positional_only) {
			params.push_back("/");
		}
		if (needs_separator && param.GetKind() == FunctionParameterKind::KEYWORD_ONLY) {
			params.push_back("*");
			needs_separator = false;
		}
		params.push_back(param.ToString());
	}
	if (close_positional_only && positional_only_count == parameters.size()) {
		params.push_back("/");
	}
	auto head = StringUtil::Format("(%s)", StringUtil::Join(params, ", "));
	// a table function prints no return type, and neither does a function that declares none (e.g. a pragma)
	if (return_type.IsType()) {
		return head + " -> " + return_type.ToString();
	}
	if (return_type.IsAny()) {
		return head + " -> " + return_type.ToString();
	}
	return head;
}

string SimpleFunction::ToString() const {
	if (RequiresCatalogAndSchemaNamePrefix(GetCatalogName(), GetSchemaName())) {
		return StringUtil::Format("%s.%s.%s%s", SQLIdentifier(GetCatalogName()), SQLIdentifier(GetSchemaName()),
		                          SQLIdentifier(name), signature.ToString());
	}
	return SQLIdentifier::ToString(name.GetIdentifierName()) + signature.ToString();
}

// add your initializer for new functions here
void BuiltinFunctions::AddCollation(const string &name, ScalarFunction function, bool combinable) {
	function.SetName(Identifier(name));
	if (combinable) {
		CollationFunctions::SetCombinable(function);
	}
	CreateScalarFunctionInfo info(std::move(function));
	info.SetQualifiedName(
	    QualifiedName(info.GetQualifiedName().Catalog(), CollationFunctions::GetSchema(), info.GetFunctionName()));
	info.internal = true;
	catalog.CreateFunction(transaction, info);
}

void BuiltinFunctions::RegisterCollations() {
	// the collations are the scalar functions of their own schema
	CreateSchemaInfo schema;
	schema.SetQualifiedName(QualifiedName({CollationFunctions::GetSchema()}, Identifier()));
	schema.internal = true;
	schema.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
	catalog.CreateSchema(transaction, schema);

	AddCollation("nocase", LowerFun::GetFunction(), true);
	AddCollation("noaccent", StripAccentsFun::GetFunction(), true);
	AddCollation("nfc", NFCNormalizeFun::GetFunction());
}

void BuiltinFunctions::Initialize() {
	RegisterTableScanFunctions();
	RegisterSQLiteFunctions();
	RegisterReadFunctions();
	RegisterTableFunctions();
	RegisterArrowFunctions();

	RegisterPragmaFunctions();

	RegisterCopyFunctions();

	RegisterCollations();

	RegisterEncodingFunctions();

	RegisterExtensionOverloads();
}

const LogicalType &ResolveReturnTypeInput::GetArgumentType(idx_t arg_idx) const {
	auto &parameter_type = function.GetArguments()[arg_idx];
	D_ASSERT(parameter_type.IsComplete());
	return parameter_type;
}

const Identifier &ResolveReturnTypeInput::GetFunctionName() const {
	return function.GetName();
}

bool ResolveReturnTypeInput::HasParameter(idx_t arg_idx) const {
	return arguments[arg_idx]->HasParameter();
}

QueryErrorContext ResolveReturnTypeInput::GetArgumentLocation(idx_t arg_idx) const {
	return QueryErrorContext(arguments[arg_idx]->GetQueryLocation());
}

vector<LogicalType> ResolveReturnTypeInput::GetArgumentTypes() const {
	vector<LogicalType> result;
	result.reserve(arguments.size());
	for (idx_t i = 0; i < arguments.size(); i++) {
		result.push_back(GetArgumentType(i));
	}
	return result;
}

string ReturnType::ToString() const {
	switch (kind) {
	case Kind::TYPE:
		return type->ToString();
	case Kind::ANY:
		return "ANY";
	case Kind::TABLE:
		return "TABLE";
	case Kind::NONE:
		return string();
	case Kind::EXPRESSION:
		throw NotImplementedException("A return type that is computed by an expression");
	default:
		throw InternalException("Unknown ReturnType kind");
	}
}

hash_t ReturnType::Hash() const {
	auto hash = duckdb::Hash(static_cast<uint8_t>(kind));
	return kind == Kind::TYPE ? duckdb::CombineHash(hash, type->Hash()) : hash;
}

bool ReturnType::operator==(const ReturnType &other) const {
	if (kind != other.kind) {
		return false;
	}
	return kind == Kind::TYPE ? *type == *other.type : resolver == other.resolver;
}

bool ReturnType::operator!=(const ReturnType &other) const {
	return !(*this == other);
}

hash_t FunctionSignature::Hash() const {
	hash_t hash = return_type.Hash();
	for (auto &param : parameters) {
		hash = duckdb::CombineHash(hash, param.GetTypeName().Hash());
		hash = duckdb::CombineHash(hash, duckdb::Hash(static_cast<uint8_t>(param.GetKind())));
	}
	if (typed_kwargs) {
		hash = duckdb::CombineHash(hash, typed_kwargs->Hash());
	}
	return hash;
}

//! Collect the packs of the signature the pattern of an expansion uses. A pack is referenced by its name inside the
//! one expansion that expands it
static void CollectExpandedPacks(const FunctionSignature &signature, const TypePattern &expansion,
                                 const TypePattern &pattern, vector<reference<const TypeVariable>> &packs) {
	if (IsExpansion(pattern)) {
		throw InvalidInputException("'%s' expands '%s', which is an expansion itself: a pack is expanded once",
		                            expansion.ToString(), pattern.ToString());
	}
	if (!HasParts(pattern)) {
		// no variable is named like a built-in type
		auto variable =
		    pattern.GetBuiltinType() == LogicalTypeId::INVALID ? signature.FindVariable(NameOf(pattern)) : nullptr;
		if (variable && variable->IsPack()) {
			packs.push_back(*variable);
		}
		return;
	}
	for (auto &argument : PartsOf(pattern)) {
		if (!IsLiteral(argument.second)) {
			CollectExpandedPacks(signature, expansion, argument.second, packs);
		}
	}
}

//! The pack of the signature an expansion expands: its pattern uses exactly one. A pack that is declared "*T" is
//! expanded as "*T" or in a pattern as "*(T[])", one that is declared "**KV" as "**KV" - and as "*KV", its types
//! without their labels, in the return type: the argument of a parameter has no labels to say what the pack is.
//! "parameter" is the parameter the expansion is in the type of, none for the return type
static const TypeVariable &VerifyExpansion(const FunctionSignature &signature, const TypePattern &expansion,
                                           optional_ptr<const FunctionParameter> parameter) {
	auto &pattern = ExpandedPattern(expansion);
	vector<reference<const TypeVariable>> packs;
	CollectExpandedPacks(signature, expansion, pattern, packs);
	const bool is_bare = !HasParts(pattern);
	if (packs.empty() && is_bare) {
		auto variable = signature.FindVariable(NameOf(pattern));
		if (variable) {
			throw InvalidInputException("Variable '%s' is not a pack: it is used as '%s', not as '%s'",
			                            variable->ToString(), pattern.ToString(), expansion.ToString());
		}
		throw InvalidInputException("'%s' is not a pack the signature declares", expansion.ToString());
	}
	if (packs.size() != 1) {
		throw InvalidInputException("'%s' expands %s: an expansion is over one pack of the signature",
		                            expansion.ToString(), packs.empty() ? "no pack" : "more than one pack");
	}
	auto &pack = packs[0].get();
	const bool is_named = expansion.Cast<TypePatternExpansion>().kind == TypePatternExpansion::ExpansionKind::NAMED;
	const bool is_named_pack = pack.GetMultiplicity() == TypeVariable::Multiplicity::NAMED_PACK;
	if (is_named && !is_named_pack) {
		throw InvalidInputException("Pack '%s' is used as '%s': its types have no labels", pack.ToString(),
		                            expansion.ToString());
	}
	if (is_named != is_named_pack && parameter) {
		throw InvalidInputException("Pack '%s' is used as '%s' by parameter '%s': a named pack is used without its "
		                            "labels in the return type only",
		                            pack.ToString(), expansion.ToString(), parameter->ToString());
	}
	return pack;
}

//! Whether a constructor of a type takes any number of types the way an expansion gives them: by position for "*T",
//! by name for "**KV"
static bool TakesPack(const vector<FunctionSignature> &constructors,
                      TypePatternExpansion::ExpansionKind expansion_kind) {
	for (auto &constructor : constructors) {
		auto variadic = expansion_kind == TypePatternExpansion::ExpansionKind::NAMED ? constructor.GetKwargs()
		                                                                             : constructor.GetArgs();
		if (variadic && variadic->GetTypeName().IsBuiltinType(LogicalTypeId::TYPE)) {
			return true;
		}
	}
	return false;
}

//! Check how a type name uses the variables of the signature, at any depth, and count the uses of the packs in
//! "uses". A pack has exactly one expansion above it. An expansion is the only argument of the type name that takes
//! it - until a type name can take one after other arguments, or one of each kind - and a built-in type has to take
//! any number of types the way the expansion gives them. It expands the pack by itself there: a pattern is matched
//! once for every argument of a variadic parameter, not for every part of a type. "parameter" is the parameter the
//! name is the type of, none for the return type
static void VerifyTypeName(const FunctionSignature &signature, const TypePattern &type,
                           optional_ptr<const FunctionParameter> parameter, identifier_map_t<idx_t> &uses) {
	if (!HasParts(type)) {
		auto variable =
		    type.GetBuiltinType() == LogicalTypeId::INVALID ? signature.FindVariable(NameOf(type)) : nullptr;
		if (variable && variable->IsPack()) {
			throw InvalidInputException("Pack '%s' is used as '%s': a pack is written with its stars where it is used",
			                            variable->ToString(), type.ToString());
		}
		return;
	}
	auto &arguments = PartsOf(type);
	for (auto &argument : arguments) {
		if (IsLiteral(argument.second)) {
			continue;
		}
		auto &use = argument.second;
		if (!IsExpansion(use)) {
			VerifyTypeName(signature, use, parameter, uses);
			continue;
		}
		auto &pack = VerifyExpansion(signature, use, parameter);
		uses[pack.GetName()]++;
		if (HasParts(ExpandedPattern(use))) {
			throw InvalidInputException("'%s' expands a pattern in '%s': a pattern is only expanded as the type of a "
			                            "variadic parameter, a type takes a pack by itself, as '%s'",
			                            use.ToString(), type.ToString(), pack.ToString());
		}
		if (arguments.size() != 1 || !argument.first.empty()) {
			throw InvalidInputException("Pack '%s' has to be the only argument of '%s', without a label",
			                            use.ToString(), type.ToString());
		}
		auto constructors = DefaultTypeGenerator::GetDefaultConstructorSignatures(NameOf(type));
		if (!constructors.empty() && !TakesPack(constructors, use.Cast<TypePatternExpansion>().kind)) {
			throw InvalidInputException("Type %s does not take the types of a pack '%s'",
			                            NameOf(type).GetIdentifierName(), use.ToString());
		}
	}
}

void FunctionSignature::VerifyVariableUses() const {
	identifier_map_t<idx_t> uses;
	for (const auto &param : parameters) {
		auto &type = param.GetTypeName();
		if (!IsExpansion(type)) {
			VerifyTypeName(*this, type, &param, uses);
			continue;
		}
		// an expansion by itself is what a variadic parameter of its kind receives: every argument is passed as the
		// pattern, which is the pack itself or a type that uses it
		auto &pack = VerifyExpansion(*this, type, &param);
		const bool is_named = type.Cast<TypePatternExpansion>().kind == TypePatternExpansion::ExpansionKind::NAMED;
		const auto variadic = is_named ? FunctionParameterKind::VAR_KEYWORD : FunctionParameterKind::VAR_POSITIONAL;
		if (param.GetKind() != variadic) {
			throw InvalidInputException("Parameter '%s' is not a type: a pack '%s' is the type of a '%s' parameter, "
			                            "or an argument of a type",
			                            param.ToString(), type.ToString(), is_named ? "**kwargs" : "*args");
		}
		uses[pack.GetName()]++;
	}
	if (return_type.IsType()) {
		auto &type = return_type.GetTypeName();
		if (IsExpansion(type)) {
			VerifyExpansion(*this, type, nullptr);
			throw InvalidInputException("The return type '%s' is not a type: a pack is an argument of a type",
			                            type.ToString());
		}
		VerifyTypeName(*this, type, nullptr, uses);
	}
	for (auto &variable : variables) {
		if (variable.IsPack() && uses.find(variable.GetName()) == uses.end()) {
			throw InvalidInputException("Pack '%s' is declared but not used", variable.ToString());
		}
	}
}

void FunctionSignature::Verify() const {
	// Check for duplicate parameter names
	identifier_set_t seen_names;
	for (const auto &param : parameters) {
		if (seen_names.find(param.GetName()) != seen_names.end()) {
			throw InvalidInputException("Duplicate parameter name: %s", param.GetName());
		}
		seen_names.insert(param.GetName());
	}

	// Every use of a variable is written as the variable is declared, and a pack is used where one can be
	VerifyVariableUses();

	// ANY is the type of the argument itself: the whole type of a parameter, not a part of one
	for (const auto &param : parameters) {
		auto &type = param.GetTypeName();
		bool uses_any = false;
		bool uses_type_variable = false;
		FindAnyAndTypeVariable(*this, type, uses_any, uses_type_variable);
		if (uses_any && (IsExpansion(type) || HasParts(type))) {
			throw InvalidInputException("Parameter '%s' uses ANY as a part of its type - declare a type variable "
			                            "instead of ANY",
			                            param.ToString());
		}
	}

	// Also check for default values that are not at the end of the positional parameters
	bool found_default_value = false;
	for (const auto &param : parameters) {
		if (param.GetKind() != FunctionParameterKind::STANDARD) {
			continue;
		}
		if (param.HasDefaultValue()) {
			found_default_value = true;
		} else if (found_default_value) {
			throw InvalidInputException(
			    "Parameters with default values must be at the end of the parameter list. Parameter %s does not "
			    "have a default value but follows a parameter with a default value.",
			    param.GetName());
		}
	}

	// And that the parameter kinds are in order:
	// positional-only, "/", standard parameters, "*args", keyword-only parameters, "**kwargs"
	bool found_args = false;
	bool found_kwargs = false;
	bool found_keyword_only = false;
	bool found_standard = false;
	for (const auto &param : parameters) {
		if (found_kwargs) {
			throw InvalidInputException("Parameter '%s' follows '**kwargs', which must be the last parameter",
			                            param.ToString());
		}
		if (param.IsVariadic() && param.HasDefaultValue()) {
			throw InvalidInputException("Variadic parameter '%s' cannot have a default value", param.ToString());
		}
		switch (param.GetKind()) {
		case FunctionParameterKind::POSITIONAL_ONLY:
			if (found_standard || found_args || found_keyword_only) {
				throw InvalidInputException(
				    "Positional-only parameter '%s' must be declared before every parameter that can be passed by name",
				    param.ToString());
			}
			break;
		case FunctionParameterKind::STANDARD:
			if (found_args || found_keyword_only) {
				throw InvalidInputException("Parameter '%s' follows '*args' and must therefore be keyword-only",
				                            param.ToString());
			}
			found_standard = true;
			break;
		case FunctionParameterKind::VAR_POSITIONAL:
			if (found_args) {
				throw InvalidInputException("A function signature can only have one '*args' parameter");
			}
			if (found_keyword_only) {
				throw InvalidInputException("Parameter '%s' cannot follow a keyword-only parameter", param.ToString());
			}
			found_args = true;
			break;
		case FunctionParameterKind::VAR_KEYWORD:
			found_kwargs = true;
			break;
		case FunctionParameterKind::KEYWORD_ONLY:
			found_keyword_only = true;
			break;
		}
	}

	if (typed_kwargs) {
		if (!found_kwargs) {
			throw InvalidInputException("A function signature with options must have a '**kwargs' parameter");
		}
		typed_kwargs->Verify();
		// a named argument binds to a parameter of its name first, so an option of the same name is never reached
		for (auto &param : parameters) {
			if (param.AcceptsName() && typed_kwargs->Find(param.GetName())) {
				throw InvalidInputException("Option %s has the same name as a parameter", param.GetName());
			}
		}
	}
}

hash_t SimpleFunction::Hash() const {
	return signature.Hash();
}

string Function::CallToString(const Identifier &catalog_name, const Identifier &schema_name, const Identifier &name,
                              const vector<LogicalType> &arguments,
                              const vector<pair<Identifier, LogicalType>> &named_arguments,
                              const LogicalType &varargs) {
	string result;
	if (RequiresCatalogAndSchemaNamePrefix(catalog_name, schema_name)) {
		result += catalog_name + "." + schema_name + ".";
	}
	result += name + "(";
	vector<string> string_arguments;
	for (auto &arg : arguments) {
		string_arguments.push_back(arg.ToString());
	}

	for (const auto &[arg_name, arg_type] : named_arguments) {
		string_arguments.push_back(StringUtil::Format("%s := %s", arg_name, arg_type.ToString()));
	}

	if (varargs.IsValid()) {
		string_arguments.push_back("[" + varargs.ToString() + "...]");
	}
	result += StringUtil::Join(string_arguments, ", ");
	return result + ")";
}

string Function::CallToString(const Identifier &catalog_name, const Identifier &schema_name, const Identifier &name,
                              const vector<LogicalType> &arguments, const LogicalType &varargs,
                              const LogicalType &return_type) {
	string result =
	    CallToString(catalog_name, schema_name, name, arguments, vector<pair<Identifier, LogicalType>> {}, varargs);
	result += " -> " + return_type.ToString();
	return result;
}

hash_t BoundSimpleFunction::Hash() const {
	hash_t hash = return_type.Hash();
	for (auto &arg : arguments) {
		hash = duckdb::CombineHash(hash, arg.Hash());
	}
	return hash;
}

idx_t BoundSimpleFunction::GetStandardArgumentCount(const FunctionSignature &signature) const {
	return positional_arguments - GetVarArgsCount(signature);
}

idx_t BoundSimpleFunction::GetVarArgsCount(const FunctionSignature &signature) const {
	const auto standard_count = signature.GetPositionalParameterCount();
	return positional_arguments > standard_count ? positional_arguments - standard_count : 0;
}

idx_t BoundSimpleFunction::GetKeywordOnlyArgumentCount(const FunctionSignature &signature) const {
	return named_arguments.size() - GetKwargsCount(signature);
}

idx_t BoundSimpleFunction::GetKwargsCount(const FunctionSignature &signature) const {
	idx_t result = 0;
	for (auto &name : named_arguments) {
		if (!signature.GetParameterIndexByName(name).IsValid()) {
			result++;
		}
	}
	return result;
}

FunctionParameterKind BoundSimpleFunction::GetArgumentParameterKind(const FunctionSignature &signature,
                                                                    idx_t argument_index) const {
	if (argument_index >= positional_arguments + named_arguments.size()) {
		throw InternalException("%s: Argument index %llu is out of range", GetName(), argument_index);
	}
	if (argument_index < signature.GetPositionalParameterCount()) {
		return signature.GetParameter(argument_index).GetKind();
	}
	if (argument_index < positional_arguments) {
		return FunctionParameterKind::VAR_POSITIONAL;
	}
	auto &name = named_arguments[argument_index - positional_arguments];
	return signature.GetParameterIndexByName(name).IsValid() ? FunctionParameterKind::KEYWORD_ONLY
	                                                         : FunctionParameterKind::VAR_KEYWORD;
}

string BoundSimpleFunction::ToString() const {
	return Function::CallToString(GetCatalogName(), GetSchemaName(), GetName(), arguments, LogicalTypeId::INVALID,
	                              return_type);
}

bool FunctionParameter::operator==(const FunctionParameter &other) const {
	return type == other.type && name == other.name && kind == other.kind;
}

bool FunctionParameter::operator!=(const FunctionParameter &other) const {
	return !(*this == other);
}

//! Whether two signatures declare the same options - compared by content, as each registration builds its own
static bool OptionSchemasEqual(optional_ptr<const TypedKwargs> lhs, optional_ptr<const TypedKwargs> rhs) {
	if (!lhs || !rhs) {
		return !lhs && !rhs;
	}
	return *lhs == *rhs;
}

bool FunctionSignature::operator==(const FunctionSignature &other) const {
	return parameters == other.parameters && return_type == other.return_type && variables == other.variables &&
	       constraints == other.constraints && OptionSchemasEqual(GetTypedKwargs(), other.GetTypedKwargs());
}

bool FunctionSignature::operator!=(const FunctionSignature &other) const {
	return !(*this == other);
}

bool FunctionSignature::IsSameOverload(const FunctionSignature &other) const {
	// the parameters a caller can pass by position, "*args" and "**kwargs", in declaration order
	auto ordered = [](const FunctionSignature &signature) {
		vector<reference<const FunctionParameter>> result;
		for (auto &param : signature.GetParameters()) {
			if (param.GetKind() != FunctionParameterKind::KEYWORD_ONLY) {
				result.push_back(param);
			}
		}
		return result;
	};
	auto lhs_ordered = ordered(*this);
	auto rhs_ordered = ordered(other);
	if (lhs_ordered.size() != rhs_ordered.size()) {
		return false;
	}
	for (idx_t i = 0; i < lhs_ordered.size(); i++) {
		auto &lhs = lhs_ordered[i].get();
		auto &rhs = rhs_ordered[i].get();
		// a positional-only and a standard parameter both take a position, which is all a call can tell apart
		auto takes_position = lhs.AcceptsPosition();
		if (takes_position != rhs.AcceptsPosition() || (!takes_position && lhs.GetKind() != rhs.GetKind())) {
			return false;
		}
		if (!IsSameType(lhs.GetTypeName(), other, rhs.GetTypeName())) {
			return false;
		}
	}
	// the keyword-only parameters, by name
	auto keywords = [](const FunctionSignature &signature) {
		identifier_map_t<TypePattern> result;
		for (auto &param : signature.GetParameters()) {
			if (param.GetKind() == FunctionParameterKind::KEYWORD_ONLY) {
				result.emplace(param.GetName(), param.GetTypeName());
			}
		}
		return result;
	};
	auto lhs_keywords = keywords(*this);
	auto rhs_keywords = keywords(other);
	if (lhs_keywords.size() != rhs_keywords.size()) {
		return false;
	}
	for (auto &entry : lhs_keywords) {
		auto match = rhs_keywords.find(entry.first);
		if (match == rhs_keywords.end() || !IsSameType(entry.second, other, match->second)) {
			return false;
		}
	}
	return true;
}

bool FunctionSignature::Equal(const FunctionSignature &other) const {
	if (parameters.size() != other.parameters.size()) {
		return false;
	}
	for (idx_t i = 0; i < parameters.size(); i++) {
		if (!IsSameType(parameters[i].GetTypeName(), other, other.parameters[i].GetTypeName()) ||
		    parameters[i].GetKind() != other.parameters[i].GetKind()) {
			return false;
		}
	}
	if (return_type != other.return_type) {
		return false;
	}
	return OptionSchemasEqual(GetTypedKwargs(), other.GetTypedKwargs());
}

//----------------------------------------------------------------------------------------------------------------------
// Bind Function Input
//----------------------------------------------------------------------------------------------------------------------
//! An unresolved parameter or an as-yet-unknown type (e.g. a macro/prepared argument), possibly cast to the argument
//! type of the function
static bool IsUnresolvedArgument(const Expression &expr) {
	if (expr.HasParameter() || expr.GetReturnType().id() == LogicalTypeId::UNKNOWN) {
		return true;
	}
	if (BoundCastExpression::IsCast(expr)) {
		return IsUnresolvedArgument(BoundCastExpression::Child(expr.Cast<BoundFunctionExpression>()));
	}
	return false;
}

Value BindFunctionInput::GetConstant(idx_t arg_idx, bool accept_null) const {
	if (arg_idx >= arguments.size()) {
		throw InternalException("%s: Argument index %llu is out of range", function.GetName(), arg_idx);
	}
	const auto &expr = *arguments[arg_idx];
	// defer binding until the argument is resolved
	if (IsUnresolvedArgument(expr)) {
		throw ParameterNotResolvedException();
	}
	// Use the argument name if available, otherwise use the argument index
	string argument_name;
	const auto resolved_count = function.GetPositionalArgumentCount() + function.GetNamedArguments().size();
	if (arg_idx < resolved_count && !GetArgumentName(arg_idx).empty()) {
		argument_name = StringUtil::Format("The %s argument", GetArgumentName(arg_idx));
	} else {
		argument_name = StringUtil::Format("Argument #%llu", arg_idx + 1);
	}
	if (!expr.IsFoldable()) {
		throw BinderException(expr, "%s in function %s must be a constant expression", argument_name,
		                      function.GetName());
	}
	auto value = ExpressionExecutor::EvaluateScalar(context, expr);
	if (!accept_null && value.IsNull()) {
		throw BinderException(expr, "%s in function %s must not be NULL", argument_name, function.GetName());
	}
	return value;
}

Value BindFunctionInput::GetConstant(const Identifier &name, bool accept_null) const {
	const auto arg_idx = GetArgumentIndex(name);
	if (!arg_idx.IsValid()) {
		throw InternalException("Function %s does not have a parameter named %s", function.GetName(), name);
	}
	return GetConstant(arg_idx.GetIndex(), accept_null);
}

optional<Value> BindFunctionInput::TryGetConstant(idx_t arg_idx) const {
	if (arg_idx >= arguments.size()) {
		return {};
	}
	const auto &expr = *arguments[arg_idx];
	if (IsUnresolvedArgument(expr)) {
		return {};
	}
	if (!expr.IsFoldable()) {
		return {};
	}
	Value result;
	if (!ExpressionExecutor::TryEvaluateScalar(context, expr, result)) {
		return {};
	}
	return result;
}

optional<Value> BindFunctionInput::TryGetConstant(const Identifier &name) const {
	const auto arg_idx = GetArgumentIndex(name);
	if (arg_idx.IsValid()) {
		return TryGetConstant(arg_idx.GetIndex());
	}
	return {};
}

const Identifier &BindFunctionInput::GetArgumentName(idx_t arg_idx) const {
	static const Identifier UNNAMED;
	// The binder lays the arguments out in the order of the signature: the positional ones fill the standard
	// parameters, then "*args" - the named ones are keyword-only parameters or "**kwargs"
	const auto positional_count = function.GetPositionalArgumentCount();
	if (arg_idx >= positional_count) {
		auto &named_arguments = function.GetNamedArguments();
		if (arg_idx - positional_count >= named_arguments.size()) {
			throw InternalException("%s: Argument index %llu is out of range", function.GetName(), arg_idx);
		}
		return named_arguments[arg_idx - positional_count];
	}
	if (arg_idx < signature.GetPositionalParameterCount()) {
		return signature.GetParameter(arg_idx).GetName();
	}
	return UNNAMED;
}

optional_idx BindFunctionInput::GetArgumentIndex(const Identifier &name) const {
	const auto resolved_count = function.GetPositionalArgumentCount() + function.GetNamedArguments().size();
	for (idx_t arg_idx = 0; arg_idx < resolved_count; arg_idx++) {
		if (GetArgumentName(arg_idx) == name) {
			return optional_idx(arg_idx);
		}
	}
	return optional_idx();
}

Binder &BindFunctionInput::GetBinder() {
	if (!binder) {
		throw InternalException("Function %s cannot be bound without a Binder", function.GetName());
	}
	return *binder;
}

FunctionBinder BindFunctionInput::NestedFunctionBinder() const {
	if (binder) {
		auto query_binder = binder;
		return FunctionBinder(*query_binder);
	}
	return FunctionBinder(context, decimal_width_limit);
}

DecimalWidthLimit BindFunctionInput::GetDecimalWidthLimit() const {
	if (binder) {
		return binder->GetDecimalWidthLimit();
	}
	if (decimal_width_limit) {
		return *decimal_width_limit;
	}
	return DecimalWidthLimit::FromSetting(context);
}

} // namespace duckdb
