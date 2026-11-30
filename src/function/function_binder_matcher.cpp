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
// Matching
//===--------------------------------------------------------------------===//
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
// Match
//===--------------------------------------------------------------------===//
//! The parts that a type has where a type of the kind of the pattern is declared: the width and scale of
//! DECIMAL(10,0) for an INTEGER passed as a DECIMAL(W, S), the element type for an array passed as a list. A NULL,
//! an unresolved parameter and a string literal have no parts of their own: every part of the pattern takes them,
//! or for a NULL what stands for the kind. Nothing is constructed - nullopt if it is not passed as one
static optional<child_list_t<Value>> CoerceToKindOf(const TypePatternType &pat, const LogicalType &type) {
	if (pat.parts.empty()) {
		return nullopt;
	}
	const auto kind = DefaultTypeGenerator::GetDefaultType(pat.name);
	const bool is_null = type.id() == LogicalTypeId::SQLNULL;
	child_list_t<Value> parts;
	if (is_null && kind == LogicalTypeId::DECIMAL) {
		parts.emplace_back(Identifier(), Value::UINTEGER(18));
		parts.emplace_back(Identifier(), Value::UINTEGER(3));
		return parts;
	}
	if (is_null && kind == LogicalTypeId::ARRAY) {
		parts.emplace_back(Identifier(), Value::TYPE(LogicalType::SQLNULL));
		parts.emplace_back(Identifier(), Value::BIGINT(1));
		return parts;
	}
	if (is_null && (kind == LogicalTypeId::GEOMETRY || kind == LogicalTypeId::GEOGRAPHY)) {
		// The one without a coordinate reference system: its definition is empty
		parts.emplace_back(Identifier(), Value(string()));
		return parts;
	}
	if (IsUntyped(type) || type.id() == LogicalTypeId::STRING_LITERAL) {
		for (auto &part : pat.parts) {
			if (part.second.GetKind() == TypePattern::Kind::EXPANSION) {
				// It has no members for a pack: the pack is not bound
				return nullopt;
			}
			parts.emplace_back(part.first, Value::TYPE(type));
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
//! anyway where the parameter uses a variable and the type is what the argument is promoted to, e.g. a BOOLEAN[]
//! passed with an INTEGER[] to (T[], T[]). This is the only place the rule lives: disable it here
static bool IsPassedToVariableLegacy(const TypeCache &cache, const TypePattern &pat, const LogicalType &arg_type,
                                     const LogicalType &param_type) {
	if (!UsesVariable(pat)) {
		return false;
	}
	LogicalType promoted;
	return LogicalType::TryGetMaxLogicalType(cache.GetContext(), arg_type, param_type, promoted, nullptr,
	                                         PromotionPolicy::NormalizeLiterals(false)) &&
	       promoted == param_type;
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

//! Collects the candidates of every variable of a signature: what the arguments bind it to
class RootResolver : public VariableResolver {
public:
	explicit RootResolver(const FunctionSignature &sig_p)
	    : sig(sig_p), candidates(sig_p.GetVariables().size()), pack_candidates(sig_p.GetVariables().size()) {
	}

	void ResolveVariable(idx_t variable, const Value &part) override {
		auto &declaration = sig.GetVariables()[variable];
		if (declaration.IsPack()) {
			// A pack is bound to its members, see ResolvePack
			return;
		}
		const bool is_type = part.type().id() == LogicalTypeId::TYPE;
		if (!declaration.IsValue()) {
			if (is_type) {
				candidates[variable].push_back(part);
			} else if (IsUntyped(part.type())) {
				// A NULL or an unresolved value stands for a type just as well
				candidates[variable].push_back(Value::TYPE(part.type()));
			}
			return;
		}
		if (!is_type) {
			candidates[variable].push_back(part);
			return;
		}
		const auto type = TypeValue::GetType(part);
		if (IsUntyped(type) || type.id() == LogicalTypeId::STRING_LITERAL) {
			// It stands for a value just as well: a NULL of it
			candidates[variable].push_back(Value(type));
		}
	}

	void ResolvePack(idx_t variable, const child_list_t<Value> &members) override {
		if (sig.GetVariables()[variable].IsPack()) {
			pack_candidates[variable].push_back(members);
		}
	}

	void MismatchLiteral() override {
		has_literal_mismatch = true;
	}

public:
	const FunctionSignature &sig;
	//! What every variable of the signature is bound to, by its index
	vector<vector<Value>> candidates;
	//! The same for the packs: every candidate is a whole pack
	vector<vector<child_list_t<Value>>> pack_candidates;
	//! Whether a value of a pattern was paired with another value
	bool has_literal_mismatch = false;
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

		auto typ_parts_next = typ_parts.begin();
		auto typ_parts_end = typ_parts.end();

		for (auto &[pat_label, pat_part] : pat_parts) {
			if (pat_part.GetKind() == TypePattern::Kind::EXPANSION) {
				// D_ASSERT this was the last pattern
				// Gobble up all the remaining argument parts
				auto &exp = pat_part.Cast<TypePatternExpansion>();

				PackResolver pack_resolver(resolver, exp.packs);
				while (typ_parts_next != typ_parts_end) {
					auto &[typ_label, typ_part] = *typ_parts_next++;
					pack_resolver.NextMember(typ_label);
					Collect(exp.pattern, typ_part, pack_resolver);
				}
				// Now resolve the collected packs
				pack_resolver.Finish();

			} else {
				if (typ_parts_next == typ_parts_end) {
					// Mismatch! The type has fewer parts than the pattern
					return;
				}
				// Consume the next part
				auto &[typ_label, typ_part] = *typ_parts_next++;
				if (pat_part.GetKind() != TypePattern::Kind::LITERAL) {
					Collect(pat_part, typ_part, resolver);
				} else if (arg_typ.GetName() == pat_typ.name &&
				           !Value::NotDistinctFrom(pat_part.Cast<TypePatternLiteral>().literal.ToValue(), typ_part)) {
					// A value the pattern gives: a type of its kind has that value
					resolver.MismatchLiteral();
				}
			}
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

//! Promote a type with the next candidate of a variable. A NULL takes the other type, a literal stays a literal
static bool TryPromote(const TypeCache &cache, optional_ptr<const DecimalWidthLimit> decimal_width_limit,
                       LogicalType &type, const LogicalType &candidate) {
	LogicalType result;
	if (!LogicalType::TryGetMaxLogicalType(cache.GetContext(), type, candidate, result, decimal_width_limit,
	                                       PromotionPolicy::NormalizeLiterals(false))) {
		return false;
	}
	type = std::move(result);
	return true;
}

//! Unify the candidates of every variable, in the order the signature declares them: a type variable is the
//! promotion of its candidates, of the kind of its constraint, a value variable is the one value they are, and a
//! pack is its members, each unified like a type variable - the pack without members if nothing binds it
static Result<vector<Value>, MatchFailure> Unify(const TypeCache &cache, const FunctionSignature &sig,
                                                 const RootResolver &root,
                                                 optional_ptr<const DecimalWidthLimit> decimal_width_limit) {
	auto &variables = sig.GetVariables();
	vector<Value> resolved;
	resolved.reserve(variables.size());
	for (idx_t variable_idx = 0; variable_idx < variables.size(); variable_idx++) {
		auto &variable = variables[variable_idx];
		auto &name = variable.GetName();
		FunctionMismatch::TemplateDeduction conflict;
		conflict.template_name = name.GetIdentifierName();

		if (variable.IsPack()) {
			auto &packs = root.pack_candidates[variable_idx];
			child_list_t<LogicalType> members;
			const auto member_count = packs.empty() ? 0 : packs[0].size();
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
			// A pack is the tuple of its members - the struct, for a named pack
			if (variable.GetMultiplicity() == TypeVariable::Multiplicity::NAMED_PACK) {
				resolved.push_back(Value::TYPE(LogicalType::STRUCT(std::move(members))));
			} else {
				vector<LogicalType> types;
				for (auto &member : members) {
					types.push_back(std::move(member.second));
				}
				resolved.push_back(Value::TYPE(LogicalType::TUPLE(std::move(types))));
			}
			continue;
		}

		auto &candidates = root.candidates[variable_idx];
		if (candidates.empty()) {
			return Err(
			    MatchFailure {0, FunctionMismatch::TemplateUnresolved {name.GetIdentifierName(), variable.IsValue()}});
		}

		if (variable.IsValue()) {
			// The candidates have to be the same value. A NULL takes the value of the others
			optional_ptr<const Value> found;
			bool is_unresolved = false;
			for (auto &candidate : candidates) {
				if (candidate.IsNull()) {
					is_unresolved = is_unresolved || candidate.type().id() == LogicalTypeId::UNKNOWN;
					continue;
				}
				if (!found) {
					found = candidate;
				} else if (!Value::NotDistinctFrom(*found, candidate)) {
					conflict.inferred_values = {*found, candidate};
					return Err(MatchFailure {0, std::move(conflict)});
				}
			}
			if (!found && is_unresolved) {
				// Only an unresolved parameter is bound to the variable
				throw ParameterNotResolvedException();
			}
			resolved.push_back(found ? *found : Value());
			continue;
		}

		LogicalType type = LogicalType::SQLNULL;
		for (auto &candidate : candidates) {
			const auto candidate_type = TypeValue::GetType(candidate);
			if (!TryPromote(cache, decimal_width_limit, type, candidate_type)) {
				conflict.inferred_types = {type, candidate_type};
				return Err(MatchFailure {0, std::move(conflict)});
			}
		}
		// throws for an unresolved parameter
		type = LogicalType::NormalizeType(type);

		// A constrained variable is a type of exactly its kind, or the type of a NULL. Nothing is converted to be
		// of the kind, and a type with an alias is a type of its own
		const auto constraint = sig.GetConstraint(name);
		const bool is_of_kind = type.id() == constraint || type.id() == LogicalTypeId::SQLNULL;
		if (constraint != LogicalTypeId::INVALID && !(type.GetAlias().empty() && is_of_kind)) {
			conflict.inferred_types = {type};
			return Err(MatchFailure {0, std::move(conflict)});
		}
		resolved.push_back(Value::TYPE(type));
	}
	return std::move(resolved);
}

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

//! What a pattern stands for with the variables as they are unified: a type, as a TYPE value, or a value for a value
//! variable or a literal - nothing if no type can be made of it, or with "strict" the error that says why. Inside
//! the pattern of an expansion, "expansion" is that expansion and "member" the member its packs stand for. If asked
//! for, "generality" is increased by the sizes of what the variables stand for, see FunctionRank
static optional<Value> Substitute(const TypePattern &pat, TypeCache &cache, const vector<Value> &resolved,
                                  optional_ptr<const TypePatternExpansion> expansion = nullptr, idx_t member = 0,
                                  bool strict = false, optional_ptr<idx_t> generality = nullptr) {
	auto substitute_variable = [&](Value value) {
		if (generality) {
			// A type variable stands for a type, a value variable for one value
			const bool is_type = value.type().id() == LogicalTypeId::TYPE && !value.IsNull();
			*generality += is_type ? TypeSize(TypeValue::GetType(value)) : 1;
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
		const bool is_expanded = expansion && std::find(expansion->packs.begin(), expansion->packs.end(),
		                                                pat_var.index) != expansion->packs.end();
		if (!is_expanded) {
			return substitute_variable(variable);
		}
		// A pack of the expansion: its member
		const auto pack = TypeValue::GetType(variable);
		if (member >= pack.GetParameterCount()) {
			if (strict) {
				throw InternalException("Pack '%s' has no member %llu", pat.ToString(), member);
			}
			return {};
		}
		return substitute_variable(pack.GetParameter(member));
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
			return substitute_variable(Value::TYPE(type));
		}
		if (type.IsComplete()) {
			return Value::TYPE(type);
		}
	}

	vector<TypeArgument> arguments;
	for (auto &[label, part] : pat_typ.parts) {
		if (part.GetKind() != TypePattern::Kind::EXPANSION) {
			auto bound_part = Substitute(part, cache, resolved, expansion, member, strict, generality);
			if (!bound_part) {
				return {};
			}
			arguments.emplace_back(label.GetIdentifierName(), *bound_part);
			continue;
		}
		// The pattern of the expansion once for every member of its packs, with the label of the member for a
		// named expansion
		auto &exp = part.Cast<TypePatternExpansion>();
		if (exp.packs.empty() || exp.packs[0] >= resolved.size() ||
		    resolved[exp.packs[0]].type().id() != LogicalTypeId::TYPE) {
			if (strict) {
				throw InternalException("'%s' is not the expansion of a pack", part.ToString());
			}
			return {};
		}
		// The members of a pack are the parts of the tuple or struct it is
		const auto pack = TypeValue::GetType(resolved[exp.packs[0]]);
		const bool is_named = exp.kind == TypePatternExpansion::ExpansionKind::NAMED;
		for (idx_t member_idx = 0; member_idx < pack.GetParameterCount(); member_idx++) {
			auto bound_member = Substitute(exp.pattern, cache, resolved, exp, member_idx, strict, generality);
			if (!bound_member) {
				return {};
			}
			arguments.emplace_back(is_named ? pack.GetParameterName(member_idx).GetIdentifierName() : string(),
			                       *bound_member);
		}
	}

	// Make the type! A constructor that does not take the parts makes none, e.g. a value variable that is a NULL
	LogicalType result;
	try {
		result = cache.Construct(pat_typ.name, arguments);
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

//! What CastFunctionSet::ImplicitCastCost returns for a cast to VARCHAR that only the old_implicit_casting setting
//! allows: more than any other cast costs
static constexpr int64_t OLD_IMPLICIT_CAST_COST = 10000000000;

//! Match the arguments, as they are laid out over the parameters, against the patterns of the parameters: collect
//! the candidates of the variables, unify them, and cast the arguments to the types the patterns then stand for.
//! TODO: value variables from the constants of arguments
static Result<FunctionBinding, MatchFailure> BindArguments(TypeCache &cache, const FunctionSignature &sig,
                                                           const FunctionCallArguments &call, ArgumentLayout layout,
                                                           bool explicit_casts,
                                                           optional_ptr<const DecimalWidthLimit> decimal_width_limit) {
	auto &arguments = layout.arguments;
	// The arguments a parameter receives are adjacent: where the ones of the parameter at "begin" end
	auto end_of_parameter = [&](idx_t begin) {
		idx_t end = begin;
		while (end < arguments.size() && arguments[end].parameter_index == arguments[begin].parameter_index) {
			end++;
		}
		return end;
	};

	// Step 1: Match the arguments against the patterns and collect the candidates of the variables
	RootResolver root(sig);
	// The arguments that do not have a value their pattern gives
	vector<bool> has_literal_mismatch(arguments.size(), false);
	auto collect = [&](const TypePattern &arg_pat, idx_t arg_idx, VariableResolver &resolver) {
		Collect(arg_pat, Value::TYPE(arguments[arg_idx].type), resolver);
		has_literal_mismatch[arg_idx] = root.has_literal_mismatch;
		root.has_literal_mismatch = false;
	};
	for (idx_t begin = 0; begin < arguments.size();) {
		const auto end = end_of_parameter(begin);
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

	// Step 2: Unify the candidates of the variables
	auto unified = Unify(cache, sig, root, decimal_width_limit);
	if (!unified) {
		return Err(std::move(unified.GetError()));
	}
	auto &resolved = *unified;

	// Step 3: Construct the final types from the patterns and variables, and cast the arguments to them
	FunctionRank rank;
	bool has_unknown_argument = false;
	optional<FunctionMismatch::IncompatibleArgument> mismatch;
	idx_t mismatch_count = 0;
	for (idx_t begin = 0; begin < arguments.size();) {
		const auto end = end_of_parameter(begin);
		auto &pat = sig.GetParameter(arguments[begin].parameter_index).GetTypeName();
		const bool is_expansion = pat.GetKind() == TypePattern::Kind::EXPANSION;
		// What is substituted and cast to: for an expansion its pattern, once for every argument
		auto &arg_pat = is_expansion ? pat.Cast<TypePatternExpansion>().pattern : pat;
		for (idx_t i = begin; i < end; i++) {
			auto &arg = arguments[i];
			optional<LogicalType> param_type;
			idx_t generality = 0;
			if (IsAny(arg_pat)) {
				// ANY takes the type of its argument
				param_type = LogicalType::NormalizeType(arg.type);
				generality = TypeSize(*param_type);
			} else {
				optional_ptr<const TypePatternExpansion> expansion;
				if (is_expansion) {
					expansion = pat.Cast<TypePatternExpansion>();
				}
				auto substituted = Substitute(arg_pat, cache, resolved, expansion, i - begin, false, generality);
				if (substituted && substituted->type().id() == LogicalTypeId::TYPE) {
					param_type = TypeValue::GetType(*substituted);
				}
			}

			// A default is not ranked, and nothing is when the arguments are cast explicitly
			const bool is_ranked = !explicit_casts && !arg.IsDefaultArgument();
			optional<int64_t> cost;
			if (param_type && (!is_ranked || arg.type.id() == LogicalTypeId::UNKNOWN)) {
				// Such an argument and an unresolved parameter only need a type
				cost = 0;
			} else if (param_type && has_literal_mismatch[i] && UsesVariable(arg_pat)) {
				// No value is cast to the one a pattern with variables gives
			} else if (param_type) {
				cost = ImplicitCastCost(cache.GetContext(), arg.type, *param_type);
				if (!cost && IsPassedToVariableLegacy(cache, arg_pat, arg.type, *param_type)) {
					cost = 0;
				}
			}

			if (!cost) {
				if (!mismatch) {
					// The first argument that cannot be passed is reported
					mismatch =
					    FunctionMismatch::IncompatibleArgument {arg.argument_index.GetIndex(), arg.parameter_index,
					                                            param_type ? *param_type : LogicalType(), true};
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
				rank.generality += generality;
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

	FunctionBinding binding;
	binding.rank = rank;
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
static LogicalType BindType(TypeCache &cache, const TypePattern &pat, const vector<Value> &resolved) {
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

const Value &FunctionBinding::GetVariableValue(const Identifier &name) const {
	auto &declared = function->GetSignature().GetVariables();
	for (idx_t i = 0; i < declared.size() && i < variables.size(); i++) {
		if (declared[i].GetName() == name) {
			return variables[i];
		}
	}
	throw InternalException("The binding resolves no variable %s", name.GetIdentifierName());
}

LogicalType FunctionBinding::GetVariableType(const Identifier &name) const {
	return TypeValue::GetType(GetVariableValue(name));
}

LogicalType FunctionBinder::BindTypeName(optional_ptr<ClientContext> context, const TypePattern &name) {
	TypeCache cache(context);
	return BindType(cache, name, vector<Value>());
}

} // namespace duckdb
