#include "duckdb/function/function_binder.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/catalog/default/default_types.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/cast/cast_function_set.hpp"
#include "duckdb/function/cast_rules.hpp"
#include "duckdb/function/type_constructor.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"

namespace duckdb {

//! What an implicit cast costs - nothing if there is none
static optional<int64_t> ImplicitCastCost(optional_ptr<ClientContext> context, const LogicalType &source,
                                          const LogicalType &target) {
	// without a context we can only consider the built-in cast rules - no registered casts are reachable
	auto cost =
	    context ? CastFunctionSet::ImplicitCastCost(*context, source, target) : CastRules::ImplicitCast(source, target);
	return cost < 0 ? optional<int64_t>() : optional<int64_t>(cost);
}

//! Why a call does not match an overload, as far as the overload itself is not needed to say it. The distance is how
//! far the call is from matching (see FunctionMismatch::GetDistance): the number of arguments that cannot be passed -
//! 0 if it is only the variables that the arguments do not determine - and more than that for the wrong shape
struct MatchFailure {
	idx_t distance;
	FunctionMismatch::Reason reason;

	auto ToError(idx_t overload, shared_ptr<const SimpleFunction> sig) -> FunctionMismatch {
		return FunctionMismatch(overload, std::move(sig), distance, reason);
	}
};

//! A NULL or an unresolved parameter: its type says nothing about the type it is passed as
static bool IsUntyped(const LogicalType &type) {
	return type.id() == LogicalTypeId::SQLNULL || type.id() == LogicalTypeId::UNKNOWN;
}

//===--------------------------------------------------------------------===//
// Layout
//===--------------------------------------------------------------------===//
//! Lay the arguments of a call out over the parameters of an overload. This is about the shape of the call only, not
//! about types: a positional argument is passed to the parameter at its position or to "*args", a named one to the
//! parameter of its name or to "**kwargs", and a parameter the call leaves out is filled by its default. Returns the
//! first reason the call does not fit: a wrong name, which often causes the counts to be off as well, then too many
//! arguments, then a parameter that is left out
static Result<ArgumentLayout, MatchFailure> GetLayout(const FunctionSignature &signature,
                                                      const FunctionCallArguments &call) {
	const auto parameter_count = signature.GetParameterCount();
	const auto positional_parameter_count = signature.GetPositionalParameterCount();
	const auto args_idx = signature.GetArgsIndex();
	const auto kwargs_idx = signature.GetKwargsIndex();
	const auto argument_count = call.GetArgumentCount();
	const auto positional_count = call.GetPositionalCount();
	// the wrong shape is further away than arguments that cannot be cast, of which there are at most this many
	const auto distance = argument_count + 1;

	// the parameter every named argument is passed to
	vector<optional_idx> named_parameters;
	for (idx_t i = positional_count; i < argument_count; i++) {
		auto param_idx = signature.GetParameterIndexByName(call.GetArgument(i).name);
		if (!param_idx.IsValid()) {
			if (!kwargs_idx.IsValid()) {
				return Err(MatchFailure {distance, FunctionMismatch::UnknownNamedArgument {i}});
			}
			param_idx = kwargs_idx;
		} else if (param_idx.GetIndex() < positional_count &&
		           signature.GetParameter(param_idx.GetIndex()).AcceptsPosition()) {
			return Err(MatchFailure {distance, FunctionMismatch::AlreadyPassedByPosition {i}});
		}
		named_parameters.push_back(param_idx);
	}

	// every argument too many is one further away
	if (!args_idx.IsValid() && !kwargs_idx.IsValid() && argument_count > parameter_count) {
		// more arguments than parameters: as no two share a name, too many of them are passed by position
		return Err(
		    MatchFailure {argument_count + (argument_count - parameter_count),
		                  FunctionMismatch::TooManyArguments {parameter_count, positional_parameter_count, true}});
	}
	if (!args_idx.IsValid() && positional_count > positional_parameter_count) {
		// there is no "*args" to receive the extra positional arguments
		return Err(MatchFailure {
		    argument_count + (positional_count - positional_parameter_count),
		    FunctionMismatch::TooManyArguments {positional_parameter_count, positional_parameter_count, true}});
	}

	ArgumentLayout layout;
	for (idx_t param_idx = 0; param_idx < parameter_count; param_idx++) {
		auto &param = signature.GetParameter(param_idx);
		// the arguments the parameter can receive: the one at its position, the positional ones that follow the
		// positional parameters for "*args", else the named ones
		idx_t begin = positional_count;
		idx_t end = argument_count;
		if (param.GetKind() == FunctionParameterKind::VAR_POSITIONAL) {
			begin = positional_parameter_count;
			end = positional_count;
		} else if (param.AcceptsPosition() && param_idx < positional_count) {
			begin = param_idx;
			end = param_idx + 1;
		}
		const auto first = layout.arguments.size();
		for (idx_t i = begin; i < end; i++) {
			if (i >= positional_count && named_parameters[i - positional_count].GetIndex() != param_idx) {
				continue;
			}
			layout.arguments.push_back({param_idx, i, call.GetArgument(i).type});
			if (param.GetKind() == FunctionParameterKind::VAR_KEYWORD) {
				layout.named_arguments.push_back(call.GetArgument(i).name);
			}
		}
		if (param.GetKind() == FunctionParameterKind::KEYWORD_ONLY) {
			layout.named_arguments.push_back(param.GetName());
		}
		if (layout.arguments.size() > first || param.IsVariadic()) {
			continue;
		}
		// the call leaves the parameter out: it is filled by its default, if it has one
		if (!param.HasDefaultValue()) {
			return Err(MatchFailure {distance, FunctionMismatch::MissingParameter {
			                                       param_idx, param.IsNamed() ? param.GetName() : Identifier()}});
		}
		layout.arguments.push_back({param_idx, optional_idx(), param.GetDefaultValue()->type()});
	}
	layout.positional_count = layout.arguments.size() - layout.named_arguments.size();
	return std::move(layout);
}

//===--------------------------------------------------------------------===//
// Collect
//===--------------------------------------------------------------------===//
//! The parts that a type has where a type of the kind of the pattern is declared: the width and scale of
//! DECIMAL(10,0) for an INTEGER passed as a DECIMAL(W, S), the element type for an array passed as a list. A NULL
//! and an unresolved parameter have no parts of their own: every part of the pattern takes them, and they have no
//! members for a pack. A string literal has no parts: it binds nothing, and is cast to the type the other arguments
//! determine. Nothing is constructed - nullopt if it is not passed as one
static optional<child_list_t<Value>> CoerceToKindOf(const TypePatternType &pat, const LogicalType &type) {
	if (pat.parts.empty()) {
		return nullopt;
	}
	const auto kind = DefaultTypeGenerator::GetDefaultType(pat.name);
	child_list_t<Value> parts;
	if (IsUntyped(type)) {
		for (auto &part : pat.parts) {
			if (part.second.GetKind() != TypePattern::Kind::EXPANSION) {
				// It has no members for a pack, see Collect
				parts.emplace_back(part.first, Value::TYPE(type));
			}
		}
		return parts;
	}
	uint32_t width, scale;
	if (kind == LogicalTypeId::DECIMAL && type.GetDecimalProperties(width, scale)) {
		// a number is passed as the decimal that holds it
		parts.emplace_back(Identifier(), Value::UINTEGER(width));
		parts.emplace_back(Identifier(), Value::UINTEGER(scale));
		return parts;
	}
	if (kind == LogicalTypeId::LIST && type.id() == LogicalTypeId::ARRAY) {
		parts.emplace_back(Identifier(), Value::TYPE(ArrayType::GetChildType(type)));
		return parts;
	}
	const bool has_pack = pat.parts.back().second.GetKind() == TypePattern::Kind::EXPANSION;
	if (kind == LogicalTypeId::TUPLE && type.id() == LogicalTypeId::STRUCT && !has_pack) {
		// A struct is passed as the tuple of its fields, by position: TUPLE(K, V) takes STRUCT(a INTEGER, b VARCHAR)
		for (auto &field : type.GetParameters()) {
			parts.emplace_back(Identifier(), field.second);
		}
		return parts;
	}
	const bool is_struct_kind = kind == LogicalTypeId::STRUCT || kind == LogicalTypeId::TUPLE;
	const bool is_struct_type = type.id() == LogicalTypeId::STRUCT || type.id() == LogicalTypeId::TUPLE;
	if (is_struct_kind && is_struct_type && type.GetParameterCount() == 0) {
		// A struct or a tuple without parts has the parts of the other kind: none
		return parts;
	}
	if (kind == LogicalTypeId::ARRAY && type.id() == LogicalTypeId::LIST) {
		// A list binds no size
		parts.emplace_back(Identifier(), Value::TYPE(ListType::GetChildType(type)));
		parts.emplace_back(Identifier(), Value(LogicalType::BIGINT));
		return parts;
	}
	return nullopt;
}

//! Whether the pattern uses a variable of the signature, at any depth
static bool UsesVariable(const TypePattern &pat) {
	switch (pat.GetKind()) {
	case TypePattern::Kind::VARIABLE:
		return true;
	case TypePattern::Kind::LITERAL:
		return false;
	case TypePattern::Kind::EXPANSION:
		return UsesVariable(pat.Cast<TypePatternExpansion>().pattern);
	case TypePattern::Kind::TYPE:
		break;
	}
	for (auto &part : pat.Cast<TypePatternType>().parts) {
		if (UsesVariable(part.second)) {
			return true;
		}
	}
	return false;
}

//! Whether the pattern is ANY by itself: it takes the type of its argument
static bool IsAny(const TypePattern &pat) {
	if (pat.GetKind() != TypePattern::Kind::TYPE) {
		return false;
	}
	auto &pat_type = pat.Cast<TypePatternType>();
	return pat_type.parts.empty() && pat.GetBuiltinType() == LogicalTypeId::ANY;
}

//! Legacy rule, to be removed: an argument that does not cast implicitly to the type of its parameter is passed
//! anyway, and cast explicitly, if it binds a type variable of the parameter - e.g. a BOOLEAN[] passed with
//! an INTEGER[] to (T[], T[]). A value variable does not pass it: a DOUBLE[3] is no FLOAT[N]. This is the only
//! place the rule lives: disable it here
static bool IsPassedToVariableLegacy(bool binds_type_variable) {
	return binds_type_variable;
}

//! Receives what the variables of a pattern are bound to while an argument is matched against it
class VariableResolver {
public:
	virtual ~VariableResolver() = default;
	//! A variable is bound to the part it is paired with: a type, as a TYPE value, or a value
	virtual void ResolveVariable(idx_t variable, const Value &part) = 0;
	//! A pack is bound to its members, each with the label of the part it is
	virtual void ResolvePack(idx_t variable, const child_list_t<Value> &members) = 0;
	//! A value the pattern gives is paired with another value: DECIMAL(18, 3) with DECIMAL(W, 0)
	virtual void MismatchLiteral() = 0;
};

//! What an argument binds a variable to
struct VariableCandidate {
	Value value;
	//! The argument that binds it, by its position in the layout
	idx_t argument;
};

//! Collects the candidates of every variable of a signature: what the arguments bind it to
class RootResolver : public VariableResolver {
public:
	RootResolver(const FunctionSignature &sig_p, idx_t argument_count)
	    : sig(sig_p), candidates(sig_p.GetVariables().size()), pack_candidates(sig_p.GetVariables().size()),
	      null_packs(sig_p.GetVariables().size(), false), has_literal_mismatch(argument_count, false),
	      binds_type_variable(argument_count, false) {
	}

	void ResolveVariable(idx_t variable, const Value &part) override {
		auto &declaration = sig.GetVariables()[variable];
		if (declaration.IsPack()) {
			// A pack is bound to its members, see ResolvePack. A NULL that is passed as the whole pack is a
			// candidate of its own: the type of a NULL, as for a type variable
			const bool is_null_type = part.type().id() == LogicalTypeId::TYPE && !part.IsNull() &&
			                          TypeValue::GetType(part).id() == LogicalTypeId::SQLNULL;
			null_packs[variable] = null_packs[variable] || is_null_type;
			return;
		}
		const bool is_type = part.type().id() == LogicalTypeId::TYPE;
		if (!declaration.IsValue()) {
			if (is_type) {
				candidates[variable].push_back({part, current_argument});
				binds_type_variable[current_argument] = true;
			} else if (IsUntyped(part.type())) {
				// A NULL or an unresolved value stands for a type just as well
				candidates[variable].push_back({Value::TYPE(part.type()), current_argument});
			}
			return;
		}
		if (!is_type) {
			candidates[variable].push_back({part, current_argument});
			return;
		}
		const auto type = TypeValue::GetType(part);
		if (IsUntyped(type) || type.id() == LogicalTypeId::STRING_LITERAL) {
			// It stands for a value just as well: a NULL of it
			candidates[variable].push_back({Value(type), current_argument});
		}
	}

	void ResolvePack(idx_t variable, const child_list_t<Value> &members) override {
		if (sig.GetVariables()[variable].IsPack()) {
			pack_candidates[variable].push_back(members);
		}
	}

	void MismatchLiteral() override {
		has_literal_mismatch[current_argument] = true;
	}

public:
	const FunctionSignature &sig;
	//! The argument that is matched, by its position in the layout
	idx_t current_argument = 0;
	//! What every variable of the signature is bound to, by its index
	vector<vector<VariableCandidate>> candidates;
	//! The same for the packs: every candidate is a whole pack
	vector<vector<child_list_t<Value>>> pack_candidates;
	//! The packs that have the type of a NULL as a candidate: it gives way to any other candidate
	vector<bool> null_packs;
	//! The arguments that do not have a value their pattern gives
	vector<bool> has_literal_mismatch;
	//! The arguments that bind a type variable
	vector<bool> binds_type_variable;
};

//! Collects the members of the packs an expansion ranges over, and passes every other binding on
class PackResolver : public VariableResolver {
public:
	PackResolver(VariableResolver &parent_p, const vector<idx_t> &packs_p)
	    : parent(parent_p), packs(packs_p), members(packs_p.size()) {
	}

	//! The next part the expansion takes: until the next call, what a pack is bound to is this member of it
	void NextMember(const Identifier &label_p) {
		label = label_p;
		member_count++;
	}
	//! Whether the part that was taken last bound a member of every pack
	bool BoundMember() const {
		for (auto &pack_members : members) {
			if (pack_members.size() != member_count) {
				return false;
			}
		}
		return true;
	}
	//! Binds the packs to their members. A pack that some part bound no member of is not bound: returns whether
	//! every pack is
	bool Finish() {
		bool is_complete = true;
		for (idx_t i = 0; i < packs.size(); i++) {
			if (members[i].size() != member_count) {
				is_complete = false;
				continue;
			}
			parent.ResolvePack(packs[i], members[i]);
		}
		return is_complete;
	}

	void ResolveVariable(idx_t variable, const Value &part) override {
		for (idx_t i = 0; i < packs.size(); i++) {
			if (variable == packs[i]) {
				members[i].emplace_back(label, part);
				return;
			}
		}
		// Not one of the packs of this expansion
		parent.ResolveVariable(variable, part);
	}

	void ResolvePack(idx_t variable, const child_list_t<Value> &pack_members) override {
		parent.ResolvePack(variable, pack_members);
	}

	void MismatchLiteral() override {
		parent.MismatchLiteral();
	}

private:
	VariableResolver &parent;
	const vector<idx_t> &packs;
	vector<child_list_t<Value>> members;
	Identifier label;
	idx_t member_count = 0;
};

static void Collect(const TypePattern &pat, const Value &arg, VariableResolver &resolver) {
	switch (pat.GetKind()) {
	case TypePattern::Kind::VARIABLE: {
		auto &var = pat.Cast<TypePatternVariable>();

		// Resolve this part
		resolver.ResolveVariable(var.index, arg);
	} break;
	case TypePattern::Kind::TYPE: {
		auto &pat_typ = pat.Cast<TypePatternType>();
		const auto &pat_parts = pat_typ.parts;

		if (pat_parts.empty()) {
			// No parts, this is ok: the cast decides
			return;
		}

		// A NULL or unresolved value is treated as that type
		const auto typ_value = IsUntyped(arg.type()) ? Value::TYPE(arg.type()) : arg;
		if (typ_value.type().id() != LogicalTypeId::TYPE) {
			// Mismatch! A value has no parts
			return;
		}

		const auto arg_typ = TypeValue::GetType(typ_value);

		// The parts of the type - or the ones it has where the kind of the pattern is declared
		child_list_t<Value> typ_parts;
		if (arg_typ.GetName() == pat_typ.name) {
			typ_parts = arg_typ.GetParameters();
		} else {
			auto coerced = CoerceToKindOf(pat_typ, arg_typ);
			if (!coerced) {
				// Mismatch! A type of another kind has no parts to pair, the cast decides
				return;
			}
			typ_parts = std::move(*coerced);
		}

		// Every part of the pattern is paired with a part of the type - and an expansion, which is the last part,
		// with all the parts the others leave
		const bool has_expansion = pat_parts.back().second.GetKind() == TypePattern::Kind::EXPANSION;
		const auto fixed_count = pat_parts.size() - (has_expansion ? 1 : 0);
		if (has_expansion ? typ_parts.size() < fixed_count : typ_parts.size() != fixed_count) {
			// Mismatch! Nothing is bound
			return;
		}

		// The parts of the type are paired with the parts of the pattern as arguments are with the parameters of a
		// function. A part without a label takes the part at its position, a part with a label - these follow the
		// ones without - the part of that label, and an expansion, which is the last part, the parts the others leave
		vector<Value> taken_parts;
		for (idx_t part_idx = 0; part_idx < fixed_count; part_idx++) {
			auto &label = pat_parts[part_idx].first;
			auto entry = label.empty() ? typ_parts.begin()
			                           : std::find_if(typ_parts.begin(), typ_parts.end(),
			                                          [&](const auto &typ_part) { return typ_part.first == label; });
			if (entry == typ_parts.end()) {
				// Mismatch! The type has no part of the label: nothing is bound
				return;
			}
			taken_parts.push_back(std::move(entry->second));
			typ_parts.erase(entry);
		}

		for (idx_t part_idx = 0; part_idx < fixed_count; part_idx++) {
			auto &pat_part = pat_parts[part_idx].second;
			auto &typ_part = taken_parts[part_idx];
			if (pat_part.GetKind() != TypePattern::Kind::LITERAL) {
				Collect(pat_part, typ_part, resolver);
			} else if (arg_typ.GetName() == pat_typ.name &&
			           !Value::NotDistinctFrom(pat_part.Cast<TypePatternLiteral>().literal.ToValue(), typ_part)) {
				// A value the pattern gives: a type of its kind has that value
				resolver.MismatchLiteral();
			}
		}
		if (has_expansion && IsUntyped(arg_typ)) {
			// A NULL has no members: the pack is bound to the type of a NULL, like a type variable. An unresolved
			// parameter binds nothing
			auto &exp = pat_parts.back().second.Cast<TypePatternExpansion>();
			for (auto &pack : exp.packs) {
				if (arg_typ.id() == LogicalTypeId::SQLNULL) {
					resolver.ResolveVariable(pack, typ_value);
				}
			}
		} else if (has_expansion) {
			auto &exp = pat_parts.back().second.Cast<TypePatternExpansion>();
			PackResolver pack_resolver(resolver, exp.packs);
			for (auto &[typ_label, typ_part] : typ_parts) {
				pack_resolver.NextMember(typ_label);
				Collect(exp.pattern, typ_part, pack_resolver);
			}
			// Now resolve the collected packs
			pack_resolver.Finish();
		}
	} break;
	case TypePattern::Kind::EXPANSION: {
		throw InternalException("Expansion nodes can only be child nodes");
	} break;
	case TypePattern::Kind::LITERAL:
	default: // Nothing to resolve
		break;
	}
}

//===--------------------------------------------------------------------===//
// Unify
//===--------------------------------------------------------------------===//
//! Promote a type with the next candidate of a variable. A NULL takes the other type, a literal stays a literal
static bool TryPromote(const TypeCache &cache, optional_ptr<const DecimalWidthLimit> decimal_width_limit,
                       LogicalType &type, const LogicalType &candidate) {
	if (type.EqualsIncludingCollation(candidate)) {
		// The same type again: two string literals stay a string literal
		return true;
	}
	LogicalType result;
	if (!LogicalType::TryGetMaxLogicalType(cache.GetContext(), type, candidate, result, decimal_width_limit,
	                                       PromotionPolicy::NormalizeLiterals(false))) {
		return false;
	}
	type = std::move(result);
	return true;
}

//! Whether a type is of the kind a constrained variable stands for, or the type of a NULL. A type with an alias is a
//! type of its own
static bool IsOfKind(const LogicalType &type, LogicalTypeId constraint) {
	// A tuple is a struct without names: it is of the kind of a struct
	const bool is_tuple_as_struct = constraint == LogicalTypeId::STRUCT && type.id() == LogicalTypeId::TUPLE;
	const bool is_of_kind = type.id() == constraint || is_tuple_as_struct || type.id() == LogicalTypeId::SQLNULL;
	return type.GetAlias().empty() && is_of_kind;
}

//! A pack is its members, each unified like a type variable: the tuple of them - the struct, for a named pack
static Result<optional<Value>, MatchFailure> UnifyPack(const TypeCache &cache, const TypeVariable &variable,
                                                       const vector<child_list_t<Value>> &packs, bool has_null_pack,
                                                       optional_ptr<const DecimalWidthLimit> decimal_width_limit) {
	auto &name = variable.GetName();
	const bool is_named = variable.GetMultiplicity() == TypeVariable::Multiplicity::NAMED_PACK;
	if (packs.empty() && has_null_pack) {
		// The type of a NULL is the only candidate: the pack is empty. With other candidates it is ignored,
		// as a type variable takes the other type in the promotion
		return Value::TYPE(is_named ? LogicalType::STRUCT(child_list_t<LogicalType>())
		                            : LogicalType::TUPLE(vector<LogicalType>()));
	}
	if (packs.empty()) {
		// No argument binds the pack: it is not determined
		return nullopt;
	}
	FunctionMismatch::TemplateDeduction conflict;
	conflict.template_name = name.GetIdentifierName();
	child_list_t<LogicalType> members;
	const auto member_count = packs[0].size();
	for (idx_t member_idx = 0; member_idx < member_count; member_idx++) {
		auto &label = packs[0][member_idx].first;
		LogicalType type = LogicalType::SQLNULL;
		for (auto &pack : packs) {
			// Every candidate has the same members, by their labels
			if (pack.size() != member_count || pack[member_idx].first != label) {
				return Err(MatchFailure {0, std::move(conflict)});
			}
			auto &member = pack[member_idx].second;
			if (member.type().id() != LogicalTypeId::TYPE) {
				return Err(MatchFailure {0, FunctionMismatch::TemplateUnresolved {name.GetIdentifierName()}});
			}
			const auto member_type = TypeValue::GetType(member);
			if (!TryPromote(cache, decimal_width_limit, type, member_type)) {
				conflict.inferred_types = {type, member_type};
				return Err(MatchFailure {0, std::move(conflict)});
			}
		}
		// throws for an unresolved parameter
		members.emplace_back(label, LogicalType::NormalizeType(type));
	}
	if (is_named) {
		return Value::TYPE(LogicalType::STRUCT(std::move(members)));
	}
	vector<LogicalType> types;
	for (auto &member : members) {
		types.push_back(std::move(member.second));
	}
	return Value::TYPE(LogicalType::TUPLE(std::move(types)));
}

//! A value variable is the one value its candidates are. A NULL takes the value of the others
static Result<optional<Value>, MatchFailure> UnifyValue(const TypeVariable &variable,
                                                        const vector<VariableCandidate> &candidates,
                                                        const vector<BoundArgument> &arguments) {
	optional_ptr<const Value> found;
	bool is_unresolved = false;
	for (auto &candidate : candidates) {
		auto &value = candidate.value;
		if (value.IsNull()) {
			is_unresolved = is_unresolved || value.type().id() == LogicalTypeId::UNKNOWN;
			continue;
		}
		if (!found) {
			found = value;
		} else if (!Value::NotDistinctFrom(*found, value)) {
			FunctionMismatch::TemplateDeduction conflict;
			conflict.template_name = variable.GetName().GetIdentifierName();
			conflict.argument = arguments[candidate.argument].argument_index;
			conflict.inferred_values = {*found, value};
			return Err(MatchFailure {0, std::move(conflict)});
		}
	}
	if (!found && is_unresolved) {
		// Only an unresolved parameter is bound to the variable
		throw ParameterNotResolvedException();
	}
	if (!found) {
		// No argument or only NULLs are bound to the variable: it is not determined
		return nullopt;
	}
	return *found;
}

//! A type variable is the promotion of its candidates, of the kind of its constraint
static Result<optional<Value>, MatchFailure> UnifyType(const TypeCache &cache, const FunctionSignature &sig,
                                                       const TypeVariable &variable,
                                                       const vector<VariableCandidate> &candidates,
                                                       const vector<BoundArgument> &arguments,
                                                       optional_ptr<const DecimalWidthLimit> decimal_width_limit) {
	if (candidates.empty()) {
		// No argument binds the variable: it is not determined
		return nullopt;
	}
	FunctionMismatch::TemplateDeduction conflict;
	conflict.template_name = variable.GetName().GetIdentifierName();
	LogicalType type = LogicalType::SQLNULL;
	for (auto &candidate : candidates) {
		const auto candidate_type = TypeValue::GetType(candidate.value);
		if (!TryPromote(cache, decimal_width_limit, type, candidate_type)) {
			conflict.argument = arguments[candidate.argument].argument_index;
			conflict.inferred_types = {type, candidate_type};
			return Err(MatchFailure {0, std::move(conflict)});
		}
	}
	// throws for an unresolved parameter
	type = LogicalType::NormalizeType(type);

	// A constrained variable is a type of its kind: what its candidates are promoted to is checked, not each of
	// them. An INTEGER is passed with a DECIMAL as the decimal they promote to
	const auto constraint = sig.GetConstraint(variable.GetName());
	if (constraint != LogicalTypeId::INVALID && !IsOfKind(type, constraint)) {
		conflict.inferred_types = {type};
		return Err(MatchFailure {0, std::move(conflict)});
	}
	return Value::TYPE(type);
}

//! Unify the candidates of one variable, by its kind
static Result<optional<Value>, MatchFailure> UnifyVariable(const TypeCache &cache, const FunctionSignature &sig,
                                                           const RootResolver &root, idx_t variable_idx,
                                                           const vector<BoundArgument> &arguments,
                                                           optional_ptr<const DecimalWidthLimit> decimal_width_limit) {
	auto &variable = sig.GetVariables()[variable_idx];
	if (variable.IsPack()) {
		auto &packs = root.pack_candidates[variable_idx];
		const bool has_null_pack = root.null_packs[variable_idx];
		return UnifyPack(cache, variable, packs, has_null_pack, decimal_width_limit);
	}
	auto &candidates = root.candidates[variable_idx];
	if (variable.IsValue()) {
		return UnifyValue(variable, candidates, arguments);
	}
	return UnifyType(cache, sig, variable, candidates, arguments, decimal_width_limit);
}

//! Unify the candidates of every variable, in the order the signature declares them. A variable that no argument
//! binds is not determined: it has no value
static Result<vector<optional<Value>>, MatchFailure> Unify(const TypeCache &cache, const FunctionSignature &sig,
                                                           const RootResolver &root,
                                                           const vector<BoundArgument> &arguments,
                                                           optional_ptr<const DecimalWidthLimit> decimal_width_limit) {
	auto &variables = sig.GetVariables();
	vector<optional<Value>> resolved;
	resolved.reserve(variables.size());
	for (idx_t variable_idx = 0; variable_idx < variables.size(); variable_idx++) {
		auto unified = UnifyVariable(cache, sig, root, variable_idx, arguments, decimal_width_limit);
		if (!unified) {
			return Err(std::move(unified.GetError()));
		}
		resolved.push_back(std::move(*unified));
	}
	return std::move(resolved);
}

//===--------------------------------------------------------------------===//
// Substitute
//===--------------------------------------------------------------------===//
//! The size of a type: the type itself and the types and values it is made of. INTEGER is 1, INTEGER[] 2 and
//! DECIMAL(18, 3) 3. The type of a NULL is 0: it says nothing
static idx_t TypeSize(const LogicalType &type) {
	if (type.id() == LogicalTypeId::SQLNULL) {
		return 0;
	}
	idx_t size = 1;
	for (auto &part : type.GetParameters()) {
		const bool is_type = part.second.type().id() == LogicalTypeId::TYPE && !part.second.IsNull();
		size += is_type ? TypeSize(TypeValue::GetType(part.second)) : 1;
	}
	return size;
}

//! How much of an argument a pattern leaves to its variables, see FunctionRank
struct Generality {
	explicit Generality(const FunctionSignature &sig_p) : sig(sig_p) {
	}

	//! A variable stands for a type or a value
	void Add(const Value &value, bool is_unconstrained) {
		const bool is_type = value.type().id() == LogicalTypeId::TYPE && !value.IsNull();
		const auto size = is_type ? TypeSize(TypeValue::GetType(value)) : 1;
		count += size;
		// The type of a NULL binds nothing, whatever stands for it
		unconstrained += is_unconstrained && size > 0 ? 1 : 0;
	}
	//! A variable that is not determined is left open altogether
	void AddUndetermined() {
		count++;
	}
	bool IsUnconstrained(idx_t variable_idx) const {
		auto &variable = sig.GetVariables()[variable_idx];
		return !variable.IsValue() && !variable.IsPack() &&
		       sig.GetConstraint(variable.GetName()) == LogicalTypeId::INVALID;
	}

	const FunctionSignature &sig;
	//! The sizes of what the variables stand for
	idx_t count = 0;
	//! How many of them are unconstrained type variables
	idx_t unconstrained = 0;
};

//! What a pattern stands for with the variables as they are unified: a type, as a TYPE value, or a value for a value
//! variable or a literal - nothing if no type can be made of it, or with "strict" the error that says why. Inside
//! the pattern of an expansion, "expansion" is that expansion and "member" the member its packs stand for. If asked
//! for, "generality" counts what the variables stand for. The types are constructed within the limit of the
//! DECIMAL widths, if one is given
static optional<Value> Substitute(const TypePattern &pat, TypeCache &cache, const vector<optional<Value>> &resolved,
                                  optional_ptr<const TypePatternExpansion> expansion = nullptr, idx_t member = 0,
                                  bool strict = false, optional_ptr<Generality> generality = nullptr,
                                  optional_ptr<const DecimalWidthLimit> decimal_width_limit = nullptr) {
	auto substitute_variable = [&](Value value, bool is_unconstrained) {
		if (generality) {
			generality->Add(value, is_unconstrained);
		}
		return value;
	};
	switch (pat.GetKind()) {
	case TypePattern::Kind::VARIABLE: {
		auto &pat_var = pat.Cast<TypePatternVariable>();
		if (pat_var.index >= resolved.size()) {
			// Nothing resolves the variables: it is the name of a type that does not exist
			if (strict) {
				throw CatalogException("Type with name %s does not exist", pat_var.name.GetIdentifierName());
			}
			return {};
		}
		auto &variable = resolved[pat_var.index];
		if (!variable) {
			// No argument binds the variable: nothing is made of it
			if (strict) {
				throw BinderException("The arguments do not determine '%s'", pat.ToString());
			}
			if (generality) {
				generality->AddUndetermined();
			}
			return {};
		}
		const bool is_expanded = expansion && std::find(expansion->packs.begin(), expansion->packs.end(),
		                                                pat_var.index) != expansion->packs.end();
		if (!is_expanded) {
			return substitute_variable(*variable, generality && generality->IsUnconstrained(pat_var.index));
		}
		// A pack of the expansion: its member
		const auto pack = TypeValue::GetType(*variable);
		if (member >= pack.GetParameterCount()) {
			if (strict) {
				throw InternalException("Pack '%s' has no member %llu", pat.ToString(), member);
			}
			return {};
		}
		// A member of a pack can be a type of any kind
		return substitute_variable(pack.GetParameter(member), true);
	}
	case TypePattern::Kind::LITERAL:
		return pat.Cast<TypePatternLiteral>().literal.ToValue();
	case TypePattern::Kind::EXPANSION:
		// An expansion is substituted as a part of a type, or as the type of a variadic parameter, see Bind
		if (strict) {
			throw InternalException("'%s' is an expansion: it is no type by itself", pat.ToString());
		}
		return {};
	case TypePattern::Kind::TYPE:
		break;
	}
	auto &pat_typ = pat.Cast<TypePatternType>();
	if (pat_typ.parts.empty()) {
		// This is a simple builtin type without any parts. ANY is a type here: the parameter that is ANY by itself
		// takes the type of its argument, see BindArguments
		const auto type = LogicalType(pat_typ.GetBuiltinType());
		if (type.id() == LogicalTypeId::ANY) {
			return substitute_variable(Value::TYPE(type), true);
		}
		if (type.IsComplete()) {
			return Value::TYPE(type);
		}
	}

	vector<TypeArgument> arguments;
	// Whether every part is made. If the generality is counted, the parts that follow one that is not are still
	// visited: they count as well
	bool has_all_parts = true;
	for (auto &[label, part] : pat_typ.parts) {
		if (part.GetKind() != TypePattern::Kind::EXPANSION) {
			auto bound_part =
			    Substitute(part, cache, resolved, expansion, member, strict, generality, decimal_width_limit);
			if (!bound_part && !generality) {
				return {};
			}
			if (!bound_part) {
				has_all_parts = false;
				continue;
			}
			arguments.emplace_back(label.GetIdentifierName(), *bound_part);
			continue;
		}
		// The pattern of the expansion once for every member of its packs, with the label of the member for a
		// named expansion
		auto &exp = part.Cast<TypePatternExpansion>();
		if (exp.packs.empty() || exp.packs[0] >= resolved.size()) {
			if (strict) {
				throw InternalException("'%s' is not the expansion of a pack", part.ToString());
			}
			return {};
		}
		if (!resolved[exp.packs[0]]) {
			// The pack is not determined
			if (strict) {
				throw BinderException("The arguments do not determine '%s'", part.ToString());
			}
			if (generality) {
				generality->AddUndetermined();
			}
			has_all_parts = false;
			continue;
		}
		// The members of a pack are the parts of the tuple or struct it is
		const auto pack = TypeValue::GetType(*resolved[exp.packs[0]]);
		const bool is_named = exp.kind == TypePatternExpansion::ExpansionKind::NAMED;
		for (idx_t member_idx = 0; member_idx < pack.GetParameterCount(); member_idx++) {
			auto bound_member =
			    Substitute(exp.pattern, cache, resolved, exp, member_idx, strict, generality, decimal_width_limit);
			if (!bound_member && !generality) {
				return {};
			}
			if (!bound_member) {
				has_all_parts = false;
				continue;
			}
			arguments.emplace_back(is_named ? pack.GetParameterName(member_idx).GetIdentifierName() : string(),
			                       *bound_member);
		}
	}

	if (!has_all_parts) {
		return {};
	}

	// Make the type! A constructor that does not take the parts makes none
	LogicalType result;
	try {
		result = cache.Construct(pat_typ.name, arguments, decimal_width_limit);
	} catch (const Exception &ex) {
		const auto error_type = ErrorData(ex).Type();
		if (strict || (error_type != ExceptionType::BINDER && error_type != ExceptionType::INVALID_INPUT)) {
			throw;
		}
		return {};
	}
	if (result.id() == LogicalTypeId::INVALID) {
		if (strict) {
			throw CatalogException("Type with name %s does not exist", pat_typ.name.GetIdentifierName());
		}
		return {};
	}
	return Value::TYPE(result);
}

//===--------------------------------------------------------------------===//
// Bind
//===--------------------------------------------------------------------===//
//! What CastFunctionSet::ImplicitCastCost returns for a cast to VARCHAR that only the old_implicit_casting setting
//! allows: more than any other cast costs
static constexpr int64_t OLD_IMPLICIT_CAST_COST = 10000000000;

//! What the cast of a NULL costs to the kind of type a pattern names: FLOAT[N] an array, STRUCT(**KV) a struct
static int64_t NullCastCost(const TypePattern &pat) {
	if (pat.GetKind() != TypePattern::Kind::TYPE) {
		return 0;
	}
	return CastRules::ImplicitCastNull(DefaultTypeGenerator::GetDefaultType(pat.Cast<TypePatternType>().name));
}

//! The arguments a parameter receives are adjacent: where the ones of the parameter at "begin" end
static idx_t EndOfParameter(const vector<BoundArgument> &arguments, idx_t begin) {
	idx_t end = begin;
	while (end < arguments.size() && arguments[end].parameter_index == arguments[begin].parameter_index) {
		end++;
	}
	return end;
}

//! Match the arguments against the patterns of their parameters and collect the candidates of the variables. Marks
//! the arguments of an expansion that bind no member of its packs
static void CollectCandidates(const FunctionSignature &sig, const FunctionCallArguments &call,
                              const vector<BoundArgument> &arguments, RootResolver &root,
                              vector<bool> &binds_no_member) {
	auto collect = [&](const TypePattern &arg_pat, idx_t arg_idx, VariableResolver &resolver) {
		root.current_argument = arg_idx;
		Collect(arg_pat, Value::TYPE(arguments[arg_idx].type), resolver);
	};
	for (idx_t begin = 0; begin < arguments.size();) {
		const auto end = EndOfParameter(arguments, begin);
		auto &pat = sig.GetParameter(arguments[begin].parameter_index).GetTypeName();
		if (pat.GetKind() == TypePattern::Kind::EXPANSION) {
			// "*args *T", "**kwargs **KV": every argument is a member of the packs, with its name as the label
			auto &exp = pat.Cast<TypePatternExpansion>();
			PackResolver pack_resolver(root, exp.packs);
			for (idx_t i = begin; i < end; i++) {
				auto &argument_index = arguments[i].argument_index;
				pack_resolver.NextMember(argument_index.IsValid() ? call.GetArgument(argument_index.GetIndex()).name
				                                                  : Identifier());
				collect(exp.pattern, i, pack_resolver);
				binds_no_member[i] = !pack_resolver.BoundMember();
			}
			pack_resolver.Finish();
		} else {
			// One argument - or every argument of "*args T", matched against the same pattern
			for (idx_t i = begin; i < end; i++) {
				collect(pat, i, root);
			}
		}
		begin = end;
	}

	// "*args *T" that receives no argument: its packs have no elements
	for (auto &variadic_idx : {sig.GetArgsIndex(), sig.GetKwargsIndex()}) {
		if (!variadic_idx.IsValid()) {
			continue;
		}
		auto &pat = sig.GetParameter(variadic_idx.GetIndex()).GetTypeName();
		const bool has_arguments = std::any_of(arguments.begin(), arguments.end(), [&](const BoundArgument &arg) {
			return arg.parameter_index == variadic_idx.GetIndex();
		});
		if (pat.GetKind() != TypePattern::Kind::EXPANSION || has_arguments) {
			continue;
		}
		for (auto &pack : pat.Cast<TypePatternExpansion>().packs) {
			root.ResolvePack(pack, child_list_t<Value>());
		}
	}
}

//! The limit bounds the DECIMAL widths the call constructs, not the ones its arguments have: a type that is made of
//! what the arguments bind is at most as wide as the widest of them. The limit that allows for that width, if the
//! arguments are wider than the limit there is
static optional<DecimalWidthLimit> InputWidthLimit(const TypeCache &cache, const vector<BoundArgument> &arguments,
                                                   optional_ptr<const DecimalWidthLimit> decimal_width_limit) {
	uint32_t max_input_width = 0;
	for (auto &argument : arguments) {
		TypeVisitor::Contains(argument.type, [&](const LogicalType &type) {
			if (type.id() == LogicalTypeId::DECIMAL) {
				max_input_width = MaxValue(max_input_width, DecimalType::GetWidth(type));
			}
			return false;
		});
	}
	const auto width_limit =
	    decimal_width_limit ? *decimal_width_limit : DecimalWidthLimit::FromSetting(cache.GetContext());
	if (max_input_width <= width_limit.width) {
		return nullopt;
	}
	return DecimalWidthLimit(width_limit.ResultWidth(max_input_width), width_limit.hint);
}

//! Construct the types of the parameters from their patterns and the variables, and pass the arguments as them:
//! every argument has to cast to the type of its parameter. Returns how well the arguments match
static Result<FunctionRank, MatchFailure> PassArguments(TypeCache &cache, const FunctionSignature &sig,
                                                        const FunctionCallArguments &call,
                                                        vector<BoundArgument> &arguments, const RootResolver &root,
                                                        const vector<bool> &binds_no_member,
                                                        const vector<optional<Value>> &resolved, bool explicit_casts,
                                                        optional_ptr<const DecimalWidthLimit> parameter_width_limit) {
	FunctionRank rank;
	bool has_unknown_argument = false;
	optional<FunctionMismatch::IncompatibleArgument> mismatch;
	// Whether the argument that is reported binds no member of a pack: that is why the others cannot be passed either
	bool mismatch_binds_no_member = false;
	idx_t mismatch_count = 0;
	for (idx_t begin = 0; begin < arguments.size();) {
		const auto end = EndOfParameter(arguments, begin);
		auto &pat = sig.GetParameter(arguments[begin].parameter_index).GetTypeName();
		const bool is_expansion = pat.GetKind() == TypePattern::Kind::EXPANSION;
		// What is substituted and cast to: for an expansion its pattern, once for every argument
		auto &arg_pat = is_expansion ? pat.Cast<TypePatternExpansion>().pattern : pat;
		for (idx_t i = begin; i < end; i++) {
			auto &arg = arguments[i];
			optional<LogicalType> param_type;
			Generality generality(sig);
			if (IsAny(arg_pat)) {
				// ANY takes the type of its argument
				param_type = LogicalType::NormalizeType(arg.type);
				generality.Add(Value::TYPE(*param_type), true);
			} else {
				optional_ptr<const TypePatternExpansion> expansion;
				if (is_expansion) {
					expansion = pat.Cast<TypePatternExpansion>();
				}
				auto substituted = Substitute(arg_pat, cache, resolved, expansion, i - begin, false, generality,
				                              parameter_width_limit);
				if (substituted && substituted->type().id() == LogicalTypeId::TYPE) {
					param_type = TypeValue::GetType(*substituted);
				}
			}

			// A default is not ranked, and nothing is when the arguments are cast explicitly
			const bool is_ranked = !explicit_casts && !arg.IsDefaultArgument();
			optional<int64_t> cost;
			if (!param_type && arg.type.id() == LogicalTypeId::UNKNOWN) {
				// The variables of the type are left to an unresolved parameter
				throw ParameterNotResolvedException();
			} else if (!param_type && arg.type.id() == LogicalTypeId::SQLNULL) {
				// The arguments do not determine the type: a NULL is passed as it is, and costs the cast to the kind
				// the parameter names
				param_type = LogicalType::SQLNULL;
				cost = is_ranked ? NullCastCost(arg_pat) : 0;
			} else if (param_type && (!is_ranked || arg.type.id() == LogicalTypeId::UNKNOWN)) {
				// Such an argument and an unresolved parameter only need a type
				cost = 0;
			} else if (param_type && root.has_literal_mismatch[i] && UsesVariable(arg_pat)) {
				// No value is cast to the one a pattern with variables gives
			} else if (param_type) {
				cost = ImplicitCastCost(cache.GetContext(), arg.type, *param_type);
				if (!cost && IsPassedToVariableLegacy(root.binds_type_variable[i])) {
					cost = 0;
				}
			}

			if (!cost) {
				if (!mismatch || (binds_no_member[i] && !mismatch_binds_no_member)) {
					// The first argument that cannot be passed is reported - the first one that binds no member of a
					// pack, if there is one
					mismatch =
					    FunctionMismatch::IncompatibleArgument {arg.argument_index.GetIndex(), arg.parameter_index,
					                                            param_type ? *param_type : LogicalType(), true};
					mismatch_binds_no_member = binds_no_member[i];
				}
				mismatch_count++;
				continue;
			}
			if (is_ranked) {
				has_unknown_argument =
				    has_unknown_argument || (arg.type.id() == LogicalTypeId::UNKNOWN &&
				                             arg.argument_index.GetIndex() < call.GetPositionalCount());
				rank.legacy_casts += *cost >= OLD_IMPLICIT_CAST_COST ? 1 : 0;
				rank.cast_cost += static_cast<idx_t>(*cost);
				rank.generality += generality.count;
				rank.unconstrained_variables += generality.unconstrained;
			}
			arg.type = std::move(*param_type);
		}
		begin = end;
	}
	if (mismatch) {
		return Err(MatchFailure {mismatch_count, std::move(*mismatch)});
	}
	if (has_unknown_argument) {
		// With a parameter of an unknown type every overload ranks the same
		rank = FunctionRank();
	}
	return rank;
}

//! The return type is made of the variables: the variable it uses that the arguments do not determine, if any
static optional<MatchFailure> CheckReturnType(const FunctionSignature &sig, const vector<optional<Value>> &resolved) {
	auto &return_type = sig.GetReturnType();
	for (idx_t variable_idx = 0; return_type.IsType() && variable_idx < resolved.size(); variable_idx++) {
		auto &variable = sig.GetVariables()[variable_idx];
		if (!resolved[variable_idx] && return_type.GetTypeName().Contains(variable.GetName())) {
			return MatchFailure {
			    0, FunctionMismatch::TemplateUnresolved {variable.GetName().GetIdentifierName(), variable.IsValue()}};
		}
	}
	return nullopt;
}

//! Match the arguments, as they are laid out over the parameters, against the patterns of the parameters: collect
//! the candidates of the variables, unify them, and cast the arguments to the types the patterns then stand for.
//! TODO: value variables from the constants of arguments
static Result<FunctionBinding, MatchFailure> BindArguments(TypeCache &cache, const FunctionSignature &sig,
                                                           const FunctionCallArguments &call, ArgumentLayout layout,
                                                           bool explicit_casts,
                                                           optional_ptr<const DecimalWidthLimit> decimal_width_limit) {
	auto &arguments = layout.arguments;

	// Step 1: Match the arguments against the patterns and collect the candidates of the variables
	RootResolver root(sig, arguments.size());
	vector<bool> binds_no_member(arguments.size(), false);
	CollectCandidates(sig, call, arguments, root, binds_no_member);

	// Step 2: Unify the candidates of the variables
	auto unified = Unify(cache, sig, root, arguments, decimal_width_limit);
	if (!unified) {
		return Err(std::move(unified.GetError()));
	}
	auto &resolved = *unified;

	// Step 3: Construct the final types from the patterns and variables, and cast the arguments to them
	const auto input_width_limit = InputWidthLimit(cache, arguments, decimal_width_limit);
	const auto parameter_width_limit =
	    input_width_limit ? optional_ptr<const DecimalWidthLimit>(&*input_width_limit) : decimal_width_limit;
	auto rank = PassArguments(cache, sig, call, arguments, root, binds_no_member, resolved, explicit_casts,
	                          parameter_width_limit);
	if (!rank) {
		return Err(std::move(rank.GetError()));
	}
	auto unresolved = CheckReturnType(sig, resolved);
	if (unresolved) {
		return Err(std::move(*unresolved));
	}

	FunctionBinding binding;
	binding.rank = *rank;
	binding.variables = std::move(resolved);
	binding.layout = std::move(layout);
	return std::move(binding);
}

Result<FunctionBinding, FunctionMismatch>
FunctionBinder::MatchOverload(TypeCache &cache, idx_t overload, shared_ptr<const SimpleFunction> function,
                              const FunctionCallArguments &call, bool explicit_casts,
                              optional_ptr<const DecimalWidthLimit> decimal_width_limit) {
	// the overload is attached here to what the arguments are matched as, or to why they are not
	const auto &sig = function->GetSignature();
	// Lay the arguments out over the parameters, then match their types against the patterns of the parameters
	auto layout = GetLayout(sig, call);
	if (!layout) {
		return Err(layout.GetError().ToError(overload, std::move(function)));
	}

	auto binding = BindArguments(cache, sig, call, std::move(*layout), explicit_casts, decimal_width_limit);
	if (!binding) {
		return Err(binding.GetError().ToError(overload, std::move(function)));
	}

	binding->overload = overload;
	binding->function = std::move(function);
	return std::move(*binding);
}

//! The type a pattern stands for with the variables as a call resolved them. Throws if no type can be made of it
static LogicalType BindType(TypeCache &cache, const TypePattern &pat, const vector<optional<Value>> &resolved) {
	auto substituted = Substitute(pat, cache, resolved, nullptr, 0, true);
	if (!substituted || substituted->type().id() != LogicalTypeId::TYPE) {
		throw InvalidInputException("'%s' is a value, not a type", pat.ToString());
	}
	return TypeValue::GetType(*substituted);
}

LogicalType FunctionBinder::BindReturnType(TypeCache &cache, const FunctionBinding &binding) {
	auto &return_type = binding.GetFunction().GetSignature().GetReturnType();
	if (!return_type.IsType()) {
		// the signature declares no type: the resolver or the bind callback of the function sets it
		return LogicalType::INVALID;
	}
	// the overload is selected by its arguments: a type that cannot be made of what they are is an error of the call
	return BindType(cache, return_type.GetTypeName(), binding.variables);
}

const optional<Value> &FunctionBinding::GetVariable(const Identifier &name) const {
	auto &declared = function->GetSignature().GetVariables();
	for (idx_t i = 0; i < declared.size() && i < variables.size(); i++) {
		if (declared[i].GetName() == name) {
			return variables[i];
		}
	}
	throw InternalException("The overload declares no variable %s", name.GetIdentifierName());
}

optional<LogicalType> FunctionBinding::TryGetTypeVariable(const Identifier &name) const {
	auto &variable = GetVariable(name);
	if (!variable) {
		return nullopt;
	}
	return TypeValue::GetType(*variable);
}

optional<Value> FunctionBinding::TryGetValueVariable(const Identifier &name) const {
	return GetVariable(name);
}

LogicalType FunctionBinder::BindTypeName(optional_ptr<ClientContext> context, const TypePattern &name) {
	TypeCache cache(context);
	return BindType(cache, name, vector<optional<Value>>());
}

} // namespace duckdb
