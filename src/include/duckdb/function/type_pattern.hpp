//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/type_pattern.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/identifier.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/parser/literal.hpp"

namespace duckdb {

class TypeVariable;
class TypePatternNode;

//! The type of a parameter as a function signature declares it, which the type of an argument is matched against:
//! INTEGER, T, DECIMAL(18, 3), MAP(K, V[]), TUPLE(*T). A pattern is one of
//! TYPE      -> the name of a type with the patterns of its parts, each optionally labelled - none for a name by itself
//! VARIABLE  -> a variable of the signature
//! LITERAL   -> a value, e.g. 18 in DECIMAL(18, 3)
//! EXPANSION -> a pattern once for every member of the packs it ranges over: "*T", "*(T[])", "**KV"
//! A pattern is built without a signature, where a variable is a name by itself like a type is. A signature resolves
//! the patterns that are added to it: the names it declares are its variables, by their index.
//! Patterns are immutable and cheap to copy, hash and compare
class TypePattern {
public:
	enum class Kind : uint8_t { TYPE = 0, VARIABLE, LITERAL, EXPANSION };

public:
	DUCKDB_API explicit TypePattern(Identifier name);
	DUCKDB_API TypePattern(Identifier name, vector<TypePattern> parts);
	//! The pattern of a type
	DUCKDB_API TypePattern(const LogicalType &type); // NOLINT: allow implicit conversion
	//! For the type constants, e.g. LogicalType::INTEGER
	DUCKDB_API TypePattern(LogicalTypeId type_id); // NOLINT: allow implicit conversion
	//! A value as a part of a type
	DUCKDB_API TypePattern(duckdb::Literal literal); // NOLINT: allow implicit conversion

public:
	//! The name of a type with labelled parts
	DUCKDB_API static TypePattern LABELLED(Identifier name, child_list_t<TypePattern> parts);
	//! The name of a variable of a signature, which the signature declares: FunctionSignature::AddVariable. It is
	//! the variable, with its index, once the pattern is added to the signature
	DUCKDB_API static TypePattern VARIABLE(const string &name);
	//! The use of a pack of a signature, "*name": the types it stands for in order, FunctionSignature::AddPack. It is
	//! the expansion of the pack by itself, EXPAND(VARIABLE(name)). In a return type the pack can be a named one:
	//! its types without their labels
	DUCKDB_API static TypePattern PACK(const string &name);
	//! The use of a named pack of a signature, "**name": its labelled types, FunctionSignature::AddNamedPack
	DUCKDB_API static TypePattern NAMED_PACK(const string &name);
	//! The expansion of a pattern that uses a pack, "*(pattern)": the pattern once for every member of the pack
	DUCKDB_API static TypePattern EXPAND(TypePattern pattern);
	//! The same with the label of every member of a named pack, "**(pattern)"
	DUCKDB_API static TypePattern EXPAND_NAMED(TypePattern pattern);
	//! The patterns of nested types, as LogicalType::LIST etc. build the types
	DUCKDB_API static TypePattern LIST(TypePattern child);
	DUCKDB_API static TypePattern ARRAY(TypePattern child, TypePattern size);
	DUCKDB_API static TypePattern ARRAY(TypePattern child, idx_t size);
	DUCKDB_API static TypePattern MAP(TypePattern key, TypePattern value);
	DUCKDB_API static TypePattern DECIMAL(TypePattern width, TypePattern scale);
	DUCKDB_API static TypePattern STRUCT(vector<pair<string, TypePattern>> children);
	DUCKDB_API static TypePattern TUPLE(vector<TypePattern> children);

public:
	inline Kind GetKind() const;
	//! The pattern as the node of its kind: TypePatternType, TypePatternVariable, TypePatternLiteral or
	//! TypePatternExpansion
	template <class T>
	inline const T &Cast() const;

	//! The built-in type the name of a type by itself stands for, INVALID for any other pattern
	DUCKDB_API LogicalTypeId GetBuiltinType() const;
	//! Whether this is the name of the given built-in type
	bool IsBuiltinType(LogicalTypeId id) const {
		return id != LogicalTypeId::INVALID && GetBuiltinType() == id;
	}

	//! Whether this pattern, a part of it, or the pattern of an expansion is the given name
	DUCKDB_API bool Contains(const Identifier &name) const;
	//! The pattern with the names that are variables of a signature as its variables, by their index, and with the
	//! packs every expansion ranges over
	DUCKDB_API TypePattern Resolve(const vector<TypeVariable> &variables) const;

	DUCKDB_API string ToString() const;
	DUCKDB_API hash_t Hash() const;
	DUCKDB_API bool operator==(const TypePattern &other) const;
	DUCKDB_API bool operator!=(const TypePattern &other) const;

private:
	explicit TypePattern(shared_ptr<const TypePatternNode> node);

private:
	shared_ptr<const TypePatternNode> node;
};

//! What a TypePattern shares: the node of its kind
class TypePatternNode {
public:
	DUCKDB_API virtual ~TypePatternNode();
	virtual auto GetKind() const -> TypePattern::Kind = 0;
	virtual auto GetHash() const -> hash_t = 0;
};

//! The name of a type, with the patterns of its parts - none for a name by itself
class TypePatternType : public TypePatternNode {
public:
	static constexpr const TypePattern::Kind KIND = TypePattern::Kind::TYPE;

	DUCKDB_API TypePatternType(Identifier name, child_list_t<TypePattern> parts);
	auto GetKind() const -> TypePattern::Kind override {
		return KIND;
	}
	auto GetHash() const -> hash_t override {
		return hash;
	}
	//! The built-in type a name by itself stands for, INVALID if it is not the name of one
	DUCKDB_API LogicalTypeId GetBuiltinType() const;

public:
	const Identifier name;
	const child_list_t<TypePattern> parts;

private:
	const hash_t hash;
};

//! A variable of a signature
class TypePatternVariable : public TypePatternNode {
public:
	static constexpr const TypePattern::Kind KIND = TypePattern::Kind::VARIABLE;

	DUCKDB_API TypePatternVariable(Identifier name, idx_t index);
	auto GetKind() const -> TypePattern::Kind override {
		return KIND;
	}
	auto GetHash() const -> hash_t override {
		return hash;
	}

public:
	const Identifier name;
	//! Its index among the variables of the signature
	const idx_t index;

private:
	const hash_t hash;
};

class TypePatternLiteral : public TypePatternNode {
public:
	static constexpr const TypePattern::Kind KIND = TypePattern::Kind::LITERAL;

	DUCKDB_API explicit TypePatternLiteral(Literal literal);
	auto GetKind() const -> TypePattern::Kind override {
		return KIND;
	}
	auto GetHash() const -> hash_t override {
		return hash;
	}

public:
	const Literal literal;

private:
	const hash_t hash;
};

//! The pattern once for every member of the packs it ranges over
class TypePatternExpansion : public TypePatternNode {
public:
	static constexpr const TypePattern::Kind KIND = TypePattern::Kind::EXPANSION;
	//! How it gives the members of its packs: in order for "*", each with its label for "**"
	enum class ExpansionKind : uint8_t { POSITIONAL = 0, NAMED };

	DUCKDB_API TypePatternExpansion(ExpansionKind kind, vector<idx_t> packs, TypePattern pattern);
	auto GetKind() const -> TypePattern::Kind override {
		return KIND;
	}
	auto GetHash() const -> hash_t override {
		return hash;
	}

public:
	const ExpansionKind kind;
	//! The packs of the signature it ranges over, by their index: the ones its pattern uses. They are known once
	//! the pattern is added to the signature
	const vector<idx_t> packs;
	const TypePattern pattern;

private:
	const hash_t hash;
};

TypePattern::Kind TypePattern::GetKind() const {
	return node->GetKind();
}

template <class T>
const T &TypePattern::Cast() const {
	D_ASSERT(T::KIND == node->GetKind());
	return static_cast<const T &>(*node);
}

} // namespace duckdb
