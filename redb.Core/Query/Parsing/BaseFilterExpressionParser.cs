using System.Linq.Expressions;
using redb.Core.Models.Contracts;
using redb.Core.Query.QueryExpressions;
using redb.Core.Utils;

namespace redb.Core.Query.Parsing;

/// <summary>
/// Base class for parsing LINQ expressions to FilterExpression.
/// Contains all DB-agnostic logic. DB-specific implementations override CheckProOnlyFeatures.
/// </summary>
public abstract class BaseFilterExpressionParser : IFilterExpressionParser
{
    /// <summary>
    /// Context flag: true when parsing WhereRedb (base fields), false for regular Where (Props).
    /// </summary>
    protected bool _isBaseFieldContext = false;

    /// <summary>
    /// Parse LINQ predicate to FilterExpression for Props fields.
    /// </summary>
    public virtual FilterExpression ParseFilter<TProps>(Expression<Func<TProps, bool>> predicate) where TProps : class
    {
        _isBaseFieldContext = false;
        CheckProOnlyFeatures(predicate.Body, "Where filter");
        return VisitExpression(predicate.Body);
    }
    
    /// <summary>
    /// Hook for backend-specific feature checks. No-op in OSS.
    /// Implementations may override to raise on unsupported expressions.
    /// </summary>
    protected virtual void CheckProOnlyFeatures(Expression body, string context)
    {
        // No-op: OSS allows all expression shapes; unsupported ones surface
        // later as concrete errors during SQL generation or execution.
    }

    /// <summary>
    /// Check property path nesting depth.
    /// No artificial limit — PVT engine supports up to 50 levels natively.
    /// Override in implementations if a backend-specific cap is needed.
    /// </summary>
    protected virtual void CheckPathDepth(int depth, string fullPath)
    {
        // Intentionally no-op: deep nested paths (e.g. Address.Building.Floor)
        // are fully supported by the SQL builder.
    }

    /// <summary>
    /// Parse LINQ predicate for base RedbObject fields (id, name, parent_id, etc.).
    /// </summary>
    public FilterExpression ParseRedbFilter(Expression<Func<IRedbObject, bool>> predicate)
    {
        _isBaseFieldContext = true;
        var result = VisitExpression(predicate.Body);
        _isBaseFieldContext = false;
        return result;
    }

    #region Expression Visitors

    /// <summary>
    /// Main visitor dispatcher.
    /// </summary>
    protected virtual FilterExpression VisitExpression(Expression expression)
    {
        return expression switch
        {
            BinaryExpression binary => VisitBinaryExpression(binary),
            UnaryExpression unary => VisitUnaryExpression(unary),
            MethodCallExpression method => VisitMethodCallExpression(method),
            ConstantExpression constant when constant.Type == typeof(bool) => 
                VisitConstantBooleanExpression(constant),
            // Support for .Where(p => p.IsActive) without explicit == true
            MemberExpression member when member.Type == typeof(bool) =>
                VisitBooleanMemberExpression(member, negated: false),
            _ => throw new NotSupportedException($"Expression type {expression.NodeType} is not supported")
        };
    }

    /// <summary>
    /// Handles boolean member expressions like p.IsActive or !p.IsActive.
    /// For Nullable&lt;T&gt;.HasValue, converts to IS [NOT] NULL check.
    /// Otherwise converts to field = true/false comparison.
    /// </summary>
    protected virtual FilterExpression VisitBooleanMemberExpression(MemberExpression member, bool negated)
    {
        // A value of the caller (a captured variable, a field or property of another object, a static member), not a
        // field of the object: it is the constant it holds now, as Where(x => true) is.
        if (!ReadsParameter(member))
        {
            var value = (bool)EvaluateExpression(member)!;
            return VisitConstantBooleanExpression(Expression.Constant(value != negated));
        }

        // Nullable<T>.HasValue → IS [NOT] NULL
        if (member.Member.Name == "HasValue" && IsNullableAccessor(member))
        {
            var property = ExtractProperty(member);
            // HasValue (negated=false) → IS NOT NULL; !HasValue (negated=true) → IS NULL
            return new NullCheckExpression(property, negated);
        }
        
        var prop = ExtractProperty(member);
        return new ComparisonExpression(prop, ComparisonOperator.Equal, !negated);
    }

    /// <summary>
    /// AND / OR of two parsed operands with a constant operand folded away, so a constant is only ever the whole
    /// condition: "a AND true" and "a OR false" are a, "a AND false" is false, "a OR true" is true. The rows a
    /// database returns for the folded condition are the rows of the written one, an unset field included.
    /// </summary>
    private FilterExpression FoldLogical(LogicalOperator op, FilterExpression left, FilterExpression right)
    {
        // The constant that decides the result alone: false for AND, true for OR.
        var deciding = op == LogicalOperator.Or;
        if (TryGetConstant(left, out var l))
            return l == deciding ? left : right;
        if (TryGetConstant(right, out var r))
            return r == deciding ? right : left;
        return new LogicalExpression(op, new[] { left, right });
    }

    /// <summary>The value of a constant condition (the node of Where(x => true / false)).</summary>
    private static bool TryGetConstant(FilterExpression filter, out bool value)
    {
        if (filter is ComparisonExpression { Property.Name: "__constant", Operator: ComparisonOperator.Equal, Value: bool b })
        {
            value = b;
            return true;
        }
        value = false;
        return false;
    }

    /// <summary>
    /// The expression reads the object of the query (the lambda parameter) somewhere inside it.
    /// </summary>
    private static bool ReadsParameter(Expression expression)
    {
        var finder = new ParameterFinder();
        finder.Visit(expression);
        return finder.Found;
    }

    private sealed class ParameterFinder : ExpressionVisitor
    {
        public bool Found { get; private set; }

        protected override Expression VisitParameter(ParameterExpression node)
        {
            Found = true;
            return node;
        }
    }

    /// <summary>
    /// A value the caller holds: it reads no field of the object and calls no database function, so it can be evaluated
    /// in .NET before the query is built.
    /// </summary>
    private bool IsCallerValue(Expression expression)
    {
        if (ReadsParameter(expression))
            return false;
        var finder = new DatabaseFunctionFinder(m => IsCustomFunctionCall(m) || IsProFunctionCall(m));
        finder.Visit(expression);
        return !finder.Found;
    }

    private sealed class DatabaseFunctionFinder(Func<MethodCallExpression, bool> isDatabaseFunction) : ExpressionVisitor
    {
        public bool Found { get; private set; }

        protected override Expression VisitMethodCall(MethodCallExpression node)
        {
            if (isDatabaseFunction(node))
            {
                Found = true;
                return node;
            }
            return base.VisitMethodCall(node);
        }
    }

    /// <summary>One side of a computed comparison: a field of the object, or a value of the caller.</summary>
    private ValueExpression Operand(Expression side) =>
        ReadsParameter(side)
            ? FieldOperand(side)
            : new ConstantValueExpression(EvaluateExpression(side), side.Type);

    /// <summary>A side that reads the object and is not itself computed must be a field of it (behind a cast).</summary>
    private ValueExpression FieldOperand(Expression side)
    {
        var field = side;
        while (field is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } conversion)
            field = conversion.Operand;
        if (TryExtractValueExpression(field) is { } computed)
            return computed;
        if (!IsPropertyAccess(field))
            throw new NotSupportedException(UnsupportedFieldPathMessage(side));
        return new PropertyValueExpression(ExtractProperty(field));
    }

    /// <summary>
    /// Binary expression visitor (AND, OR, comparisons, arithmetic).
    /// </summary>
    protected virtual FilterExpression VisitBinaryExpression(BinaryExpression binary)
    {
        switch (binary.NodeType)
        {
            case ExpressionType.AndAlso:
                return FoldLogical(LogicalOperator.And, VisitExpression(binary.Left), VisitExpression(binary.Right));

            case ExpressionType.OrElse:
                return FoldLogical(LogicalOperator.Or, VisitExpression(binary.Left), VisitExpression(binary.Right));

            case ExpressionType.Equal:
                return VisitComparisonExpression(binary, ComparisonOperator.Equal);

            case ExpressionType.NotEqual:
                return VisitComparisonExpression(binary, ComparisonOperator.NotEqual);

            case ExpressionType.GreaterThan:
                return VisitComparisonExpression(binary, ComparisonOperator.GreaterThan);

            case ExpressionType.GreaterThanOrEqual:
                return VisitComparisonExpression(binary, ComparisonOperator.GreaterThanOrEqual);

            case ExpressionType.LessThan:
                return VisitComparisonExpression(binary, ComparisonOperator.LessThan);

            case ExpressionType.LessThanOrEqual:
                return VisitComparisonExpression(binary, ComparisonOperator.LessThanOrEqual);

            case ExpressionType.Add:
            case ExpressionType.Subtract:
            case ExpressionType.Multiply:
            case ExpressionType.Divide:
            case ExpressionType.Modulo:
                return VisitArithmeticComparisonExpression(binary);

            default:
                throw new NotSupportedException($"Binary operator {binary.NodeType} is not supported");
        }
    }
    
    /// <summary>
    /// Arithmetic expression as top-level is not allowed.
    /// </summary>
    protected virtual FilterExpression VisitArithmeticComparisonExpression(BinaryExpression binary)
    {
        throw new NotSupportedException(
            $"Arithmetic expression ({binary.NodeType}) must be part of a comparison. " +
            "Use: Where(p => p.Price * 2 > 100), not: Where(p => p.Price * 2)");
    }

    /// <summary>
    /// Comparison expression visitor.
    /// </summary>
    protected virtual FilterExpression VisitComparisonExpression(BinaryExpression binary, ComparisonOperator op)
    {
        if ((op == ComparisonOperator.Equal || op == ComparisonOperator.NotEqual) && TryEnumComparison(binary, op) is { } byName)
            return byName;

        // A side that does not read the queried object is a value of the caller (tag + "-none", a + 1, x ?? "d"): it is
        // evaluated here, once, whatever its shape. A database function stays an expression even without a field.
        var leftValueExpr = IsCallerValue(binary.Left) ? null : TryExtractValueExpression(binary.Left);
        var rightValueExpr = IsCallerValue(binary.Right) ? null : TryExtractValueExpression(binary.Right);

        if (leftValueExpr != null || rightValueExpr != null)
        {
            return CreateExtendedComparison(binary, op, leftValueExpr, rightValueExpr);
        }

        // A field against a field (p.A == p.B): both sides are operands of a computed comparison.
        if (ReadsParameter(binary.Left) && ReadsParameter(binary.Right))
        {
            return CreateExtendedComparison(binary, op, FieldOperand(binary.Left), FieldOperand(binary.Right));
        }

        var (property, value) = ExtractPropertyAndValue(binary);

        if (value is IRedbListItem listItem)
        {
            // Bare ListItem field path (e.g. "Status") defaults to .Value
            // (string) on the SQL side. Direct comparison against a
            // RedbListItem instance always means "match by id", so route
            // through the .Id (bigint) accessor.
            if (!property.Name.Contains('.'))
            {
                property = property with { Name = property.Name + ".Id", Type = typeof(long) };
            }
            return new ComparisonExpression(property, op, listItem.Id);
        }

        if (value != null && value.GetType().IsEnum)
        {
            value = value.ToString();
        }

        if (value == null)
        {
            return op is ComparisonOperator.Equal or ComparisonOperator.NotEqual
                ? new NullCheckExpression(property, op == ComparisonOperator.Equal)
                : OrderedAgainstNull(binary, op);
        }

        // The comparison is kept as field-operator-value: a field on the right turns the operator around, 5 > p.Age is
        // p.Age < 5.
        if (!IsPropertyAccess(binary.Left))
            op = op switch
            {
                ComparisonOperator.GreaterThan => ComparisonOperator.LessThan,
                ComparisonOperator.GreaterThanOrEqual => ComparisonOperator.LessThanOrEqual,
                ComparisonOperator.LessThan => ComparisonOperator.GreaterThan,
                ComparisonOperator.LessThanOrEqual => ComparisonOperator.GreaterThanOrEqual,
                _ => op,
            };

        return new ComparisonExpression(property, op, value);
    }

    /// <summary>
    /// <c>p.F &gt; x</c> (or <c>&gt;=</c>, <c>&lt;</c>, <c>&lt;=</c>, either side) with <c>x</c> null: C# finds no object,
    /// with a value or without. The comparison goes to the database as it is written, the field against NULL, which SQL
    /// holds unknown, and so its negation: the rule of a field without a value (README).
    /// </summary>
    private FilterExpression OrderedAgainstNull(BinaryExpression binary, ComparisonOperator op)
    {
        var fieldOnLeft = ReadsParameter(binary.Left);
        var field = FieldOperand(fieldOnLeft ? binary.Left : binary.Right);
        var empty = new ConstantValueExpression(null, (fieldOnLeft ? binary.Right : binary.Left).Type);
        return fieldOnLeft
            ? CreateExtendedComparison(binary, op, field, empty)
            : CreateExtendedComparison(binary, op, empty, field);
    }
    
    /// <summary>
    /// <c>p.Kind == Shade.Green</c> and <c>!=</c>, nullable or not, with a constant or a caller's value: C# compares an
    /// enum as its underlying number, so the field arrives wrapped in a conversion and the value as a number. The field is
    /// taken from under the conversion and the value turned back into the enum, so the filter compares the stored name,
    /// as for a string field. Null for any other comparison.
    /// </summary>
    private FilterExpression? TryEnumComparison(BinaryExpression binary, ComparisonOperator op)
    {
        var left = UnwrapEnumConversion(binary.Left);
        var right = UnwrapEnumConversion(binary.Right);
        if (ReferenceEquals(left, binary.Left) && ReferenceEquals(right, binary.Right))
            return null;

        Expression field, other;
        if (left != binary.Left && IsPropertyAccess(left) && !ReadsParameter(binary.Right))
            (field, other) = (left, binary.Right);
        else if (right != binary.Right && IsPropertyAccess(right) && !ReadsParameter(binary.Left))
            (field, other) = (right, binary.Left);
        else
            return null;

        var enumType = Nullable.GetUnderlyingType(field.Type) ?? field.Type;
        var property = ExtractProperty(field);
        var value = EvaluateExpression(other);
        if (value == null)
            return new NullCheckExpression(property, op == ComparisonOperator.Equal);
        var name = (value.GetType().IsEnum ? value : Enum.ToObject(enumType, value)).ToString()!;
        return new ComparisonExpression(property, op, name);

        static Expression UnwrapEnumConversion(Expression expression)
        {
            while (expression is UnaryExpression { NodeType: ExpressionType.Convert } convert
                   && (Nullable.GetUnderlyingType(convert.Operand.Type) ?? convert.Operand.Type).IsEnum)
                expression = convert.Operand;
            return expression;
        }
    }

    /// <summary>
    /// Extended comparison with ValueExpression (arithmetic/functions).
    /// </summary>
    protected virtual FilterExpression CreateExtendedComparison(
        BinaryExpression binary, 
        ComparisonOperator op,
        ValueExpression? leftValueExpr,
        ValueExpression? rightValueExpr)
    {
        // The other side is a field of the object (p.A == p.B + 1) or a value of the caller (p.A + 1 == limit).
        if (leftValueExpr != null && rightValueExpr == null)
            rightValueExpr = Operand(binary.Right);
        else if (rightValueExpr != null && leftValueExpr == null)
            leftValueExpr = Operand(binary.Left);

        var dummyProperty = new QueryExpressions.PropertyInfo(
            "__computed", typeof(object), _isBaseFieldContext);
        
        return new ComparisonExpression(dummyProperty, op, null)
        {
            LeftExpression = leftValueExpr,
            RightExpression = rightValueExpr
        };
    }
    
    /// <summary>
    /// Try to extract ValueExpression from Expression (arithmetic, functions).
    /// Returns null for simple property/constant.
    /// </summary>
    protected virtual ValueExpression? TryExtractValueExpression(Expression expression)
    {
        return expression switch
        {
            BinaryExpression binary when IsArithmeticExpression(binary) =>
                CreateArithmeticExpression(binary),

            // x ?? y — Coalesce (binary, right-associative; flattened to n-ary).
            BinaryExpression binary when binary.NodeType == ExpressionType.Coalesce =>
                CreateCoalesceExpression(binary),

            // C# ternary: cond ? a : b
            System.Linq.Expressions.ConditionalExpression cond =>
                CreateConditionalValueExpression(cond),
            
            MethodCallExpression method when IsCustomFunctionCall(method) =>
                CreateCustomFunctionExpression(method),
            
            MethodCallExpression method when IsProFunctionCall(method) =>
                CreateFunctionCallExpression(method),
            
            MemberExpression member when IsDateTimePropertyAccess(member) =>
                CreateDateTimeFunctionExpression(member),
            
            MemberExpression member when member.Member.Name == "Length" && 
                                         member.Expression is MethodCallExpression innerMethod &&
                                         IsProFunctionCall(innerMethod) =>
                new FunctionCallExpression(PropertyFunction.Length, CreateFunctionCallExpression(innerMethod)),

            // (any-ValueExpression).Length — e.g. `(s ?? "n/a").Length`. Falls through
            // for simple property paths (which the legacy emitter handles via
            // PropertyFunction.Length on the property column directly).
            MemberExpression member when member.Member.Name == "Length" &&
                                         member.Expression != null &&
                                         member.Expression.Type == typeof(string) &&
                                         member.Expression is not MemberExpression &&
                                         member.Expression is not MethodCallExpression &&
                                         TryExtractValueExpression(member.Expression) is { } innerValue =>
                new FunctionCallExpression(PropertyFunction.Length, innerValue),

            // arr.Length (C# compiles array .Length as ExpressionType.ArrayLength UnaryExpression,
            // not a regular MemberExpression). ArrayLength is array-only (IL ldlen), so translate
            // to PropertyFunction.Count: Pro path emits array_length(col,1), PVT path uses .$count.
            UnaryExpression unaryArr when unaryArr.NodeType == ExpressionType.ArrayLength &&
                                          unaryArr.Operand is MemberExpression arrMember =>
                new FunctionCallExpression(
                    PropertyFunction.Count,
                    new PropertyValueExpression(ExtractPropertyFromMember(arrMember))),
            
            _ => null
        };
    }

    /// <summary>
    /// Unary expression visitor (NOT).
    /// </summary>
    protected virtual FilterExpression VisitUnaryExpression(UnaryExpression unary)
    {
        switch (unary.NodeType)
        {
            case ExpressionType.Not:
                // Special case for !p.IsActive - convert to field = false
                if (unary.Operand is MemberExpression member && member.Type == typeof(bool))
                {
                    return VisitBooleanMemberExpression(member, negated: true);
                }
                var operand = VisitExpression(unary.Operand);
                if (TryGetConstant(operand, out var constantOperand))
                    return VisitConstantBooleanExpression(Expression.Constant(!constantOperand));
                return new LogicalExpression(LogicalOperator.Not, new[] { operand });

            default:
                throw new NotSupportedException($"Unary operator {unary.NodeType} is not supported");
        }
    }

    /// <summary>
    /// Method call expression visitor.
    /// </summary>
    protected virtual FilterExpression VisitMethodCallExpression(MethodCallExpression method)
    {
        var methodName = method.Method.Name;
        var declaringType = method.Method.DeclaringType;

        if (declaringType == typeof(string))
        {
            return methodName switch
            {
                "Contains" => VisitStringMethodWithComparison(method, ComparisonOperator.Contains, ComparisonOperator.ContainsIgnoreCase),
                "StartsWith" => VisitStringMethodWithComparison(method, ComparisonOperator.StartsWith, ComparisonOperator.StartsWithIgnoreCase),
                "EndsWith" => VisitStringMethodWithComparison(method, ComparisonOperator.EndsWith, ComparisonOperator.EndsWithIgnoreCase),
                _ => throw new NotSupportedException($"String method {methodName} is not supported")
            };
        }

        // Regex.IsMatch(input, pattern[, options]) -> ComparisonExpression with
        // LeftExpression=input, RightExpression=pattern, RegexMatch / RegexMatchIgnoreCase.
        if (declaringType == typeof(System.Text.RegularExpressions.Regex)
            && methodName == "IsMatch")
        {
            return VisitRegexIsMatch(method);
        }

        if (declaringType == typeof(Enumerable))
        {
            return methodName switch
            {
                "Contains" => VisitEnumerableContains(method),
                "Any" => VisitEnumerableAny(method),
                _ => throw new NotSupportedException($"Enumerable method {methodName} is not supported")
            };
        }

        // C# 13 / .NET 9 resolves `array.Contains(x)` to the ReadOnlySpan overload
        // (System.MemoryExtensions.Contains) instead of Enumerable.Contains — same
        // 2-arg (source, value) shape, same IN translation. The source arg is a
        // ReadOnlySpan Convert over the underlying array/list; a ref struct cannot
        // be compiled by EvaluateExpression, so unwrap the conversion back to the
        // collection first.
        // C# 14 / .NET 10 binds it over an array of a type that is not IEquatable (a nullable value type) to the
        // overload with a comparer, and passes the default null comparer: the same IN. A comparer given by the
        // caller has no SQL form and is refused below.
        if (declaringType == typeof(MemoryExtensions)
            && methodName == "Contains"
            && (method.Arguments.Count == 2
                || method.Arguments.Count == 3 && method.Arguments[2] is ConstantExpression { Value: null }))
        {
            // The receiver is a ReadOnlySpan<T> built from the underlying array —
            // the compiler emits the array→span conversion as a Call (op_Implicit /
            // AsSpan) or, less commonly, a Convert. A ref struct can't be compiled /
            // invoked by EvaluateExpression, so peel it back to the source collection.
            var source = method.Arguments[0] switch
            {
                UnaryExpression { NodeType: ExpressionType.Convert } u => u.Operand,
                MethodCallExpression { Arguments.Count: >= 1 } c => c.Arguments[0],
                var other => other
            };
            return VisitContainsCore(source, method.Arguments[1]);
        }

        if (methodName == "Contains" && method.Object != null)
        {
            var objectType = method.Object.Type;
            
            if (objectType.IsArray)
            {
                return VisitCollectionContains(method);
            }
            
            if (objectType.IsGenericType)
            {
                var genericDef = objectType.GetGenericTypeDefinition();
                if (genericDef == typeof(List<>) || 
                    genericDef == typeof(IList<>) ||
                    genericDef == typeof(ICollection<>) ||
                    genericDef == typeof(IEnumerable<>) ||
                    objectType.GetInterfaces().Any(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IEnumerable<>)))
                {
                    return VisitCollectionContains(method);
                }
            }
        }
        
        if (methodName == "ContainsKey" && method.Object != null && IsDictionaryType(method.Object.Type))
        {
            return VisitDictionaryContainsKey(method);
        }

        throw new NotSupportedException($"Method {declaringType?.Name}.{methodName} is not supported");
    }

    /// <summary>
    /// Constant boolean expression visitor.
    /// </summary>
    protected virtual FilterExpression VisitConstantBooleanExpression(ConstantExpression constant)
    {
        var value = (bool)constant.Value!;
        var dummyProperty = new QueryExpressions.PropertyInfo("__constant", typeof(bool), false);
        return new ComparisonExpression(dummyProperty, ComparisonOperator.Equal, value);
    }

    #endregion

    #region String Methods

    /// <summary>
    /// String methods with StringComparison support.
    /// </summary>
    protected virtual FilterExpression VisitStringMethodWithComparison(
        MethodCallExpression method, 
        ComparisonOperator caseSensitiveOp, 
        ComparisonOperator ignoreCaseOp)
    {
        if (method.Object == null)
            throw new ArgumentException("String method must have an object instance");

        var op = caseSensitiveOp;
        if (method.Arguments.Count == 2)
        {
            var stringComparison = EvaluateStringComparison(method.Arguments[1]);
            op = IsIgnoreCaseComparison(stringComparison) ? ignoreCaseOp : caseSensitiveOp;
        }
        else if (method.Arguments.Count != 1)
        {
            throw new NotSupportedException($"String method with {method.Arguments.Count} arguments is not supported");
        }

        var value = EvaluateExpression(method.Arguments[0]);

        // LHS may be a computed value (string concat, ToLower over concat, Substring, etc.).
        // ExtractProperty only handles property paths and bare string-function chains;
        // anything richer (e.g. `(a + " " + b).ToLower()`) must go through the computed
        // $expr / arithmetic ComparisonExpression route. A property path keeps the
        // simple-field SQL fast path (and its refusals: an element by index inside it is
        // refused, not computed); any other shape goes the computed way.
        if (IsPropertyPathShape(method.Object))
        {
            var property = ExtractProperty(method.Object);
            return new ComparisonExpression(property, op, value);
        }

        var leftValueExpr = TryExtractValueExpression(method.Object)
            ?? throw new NotSupportedException(
                $"Cannot translate LHS of string method '{method.Method.Name}': {method.Object}");

        var dummyProperty = new QueryExpressions.PropertyInfo(
            "__computed", typeof(bool), _isBaseFieldContext);

        return new ComparisonExpression(dummyProperty, op, null)
        {
            LeftExpression = leftValueExpr,
            RightExpression = new ConstantValueExpression(value, method.Arguments[0].Type)
        };
    }

    /// <summary>
    /// Regex.IsMatch(input, pattern[, options]) — builds computed ComparisonExpression
    /// routed through PVT $expr / PG '~' '~*'.
    /// </summary>
    protected virtual FilterExpression VisitRegexIsMatch(MethodCallExpression method)
    {
        if (method.Arguments.Count < 2)
            throw new NotSupportedException("Regex.IsMatch requires (input, pattern[, options]).");

        var inputExpr   = ExtractValueExpression(method.Arguments[0]);
        var patternExpr = ExtractValueExpression(method.Arguments[1]);

        var op = ComparisonOperator.RegexMatch;
        if (method.Arguments.Count >= 3)
        {
            var optsValue = EvaluateExpression(method.Arguments[2]);
            if (optsValue is System.Text.RegularExpressions.RegexOptions opts
                && (opts & System.Text.RegularExpressions.RegexOptions.IgnoreCase) != 0)
            {
                op = ComparisonOperator.RegexMatchIgnoreCase;
            }
        }

        var dummyProperty = new QueryExpressions.PropertyInfo(
            "__computed", typeof(bool), _isBaseFieldContext);

        return new ComparisonExpression(dummyProperty, op, null)
        {
            LeftExpression = inputExpr,
            RightExpression = patternExpr
        };
    }

    protected StringComparison EvaluateStringComparison(Expression comparisonExpression)
    {
        var value = EvaluateExpression(comparisonExpression);
        return value is StringComparison comparison ? comparison : StringComparison.Ordinal;
    }

    protected bool IsIgnoreCaseComparison(StringComparison comparison)
    {
        return comparison is 
            StringComparison.CurrentCultureIgnoreCase or 
            StringComparison.InvariantCultureIgnoreCase or 
            StringComparison.OrdinalIgnoreCase;
    }

    #endregion

    #region Collection Methods

    /// <summary>
    /// Enumerable.Contains visitor.
    /// </summary>
    protected virtual FilterExpression VisitEnumerableContains(MethodCallExpression method)
    {
        if (method.Arguments.Count != 2)
            throw new ArgumentException("Contains method must have exactly 2 arguments");

        return VisitContainsCore(method.Arguments[0], method.Arguments[1]);
    }

    /// <summary>
    /// Core of a 2-arg <c>Contains(source, value)</c> translation — shared by
    /// <see cref="VisitEnumerableContains"/> (<c>Enumerable.Contains</c>) and the
    /// <c>MemoryExtensions.Contains</c> span overload that C# 13 / .NET 9 binds
    /// <c>array.Contains(x)</c> to. Produces an IN-clause (value is a row property,
    /// source is a constant collection) or an array-contains (source is the row's
    /// array property).
    /// </summary>
    protected FilterExpression VisitContainsCore(Expression sourceExpression, Expression valueExpression)
    {
        // Peel conversions before looking for a property. Under `Nullable enable` on .NET 10 the
        // span overload of array.Contains wraps the collection twice: op_Implicit around a Convert
        // around the member access. Unwrapping only the op_Implicit leaves a Convert node, which is
        // not a MemberExpression, so both branches below missed and every `x.Tags.Contains(...)`
        // over a `T[]?` property threw "Unsupported Contains expression structure".
        sourceExpression = StripConversions(sourceExpression);
        valueExpression = StripConversions(valueExpression);

        if (IsPropertyAccess(valueExpression))
        {
            var property = ExtractProperty(valueExpression);
            var values = EvaluateExpression(sourceExpression);

            if (values is System.Collections.IEnumerable enumerable)
                return InListExpression(property, enumerable);
            if (values == null)
                throw NullContainsList(sourceExpression);
        }
        else if (IsPropertyAccess(sourceExpression))
        {
            var arrayProperty = ExtractProperty(sourceExpression);
            var value = EvaluateExpression(valueExpression);
            if (value is IRedbListItem listItem) value = listItem.Id;
            return new ComparisonExpression(arrayProperty, ComparisonOperator.ArrayContains, value);
        }

        throw new NotSupportedException("Unsupported Contains expression structure");
    }

    /// <summary>
    /// The membership test of <c>list.Contains(p.F)</c>. Each value is spelled as a single comparison value of the
    /// same kind is (a list item by its id, an enum by its name). A null in the list is dropped: <c>[a, null]</c> filters
    /// as <c>[a]</c>, and a list of nulls only as an empty list. This is the one place the rule for a null in the list is
    /// decided (the owner's choice, 2026-11-19). Objects without a value for the field match neither Contains nor
    /// !Contains, as they match neither == nor != (write <c>|| p.F == null</c> to include them).
    /// </summary>
    /// <summary>The list of a Contains filter is itself null: said as such, not as an unsupported expression.</summary>
    private static ArgumentNullException NullContainsList(Expression list) =>
        new("list", $"The list of a Contains filter is null ('{list}'). Pass an empty list to match no object.");

    private static InExpression InListExpression(QueryExpressions.PropertyInfo property, System.Collections.IEnumerable list)
    {
        var raw = list.Cast<object?>().ToList();
        var values = raw.Where(v => v != null).Select(v => v switch
        {
            IRedbListItem item => item.Id,
            Enum e => e.ToString(),
            _ => v
        }).ToList();

        if (values.Count > 0 && raw.Any(v => v is IRedbListItem) && !property.Name.Contains('.'))
            property = property with { Name = property.Name + ".Id", Type = typeof(long) };

        return new InExpression(property, values!.Cast<object>().ToList());
    }

    /// <summary>
    /// Removes Convert / ConvertChecked wrappers the compiler puts around an operand. They carry no
    /// meaning for us: the value is evaluated the same either way, and the property behind them is
    /// the one we need to name. Written as a loop because the wrappers nest.
    /// </summary>
    private static Expression StripConversions(Expression expression)
    {
        while (expression is UnaryExpression
               { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } unary)
        {
            expression = unary.Operand;
        }

        return expression;
    }

    /// <summary>
    /// Enumerable.Any visitor.
    /// </summary>
    protected virtual FilterExpression VisitEnumerableAny(MethodCallExpression method)
    {
        // Enumerable.Any(source) — 1-arg form. Translate to: element count of source > 0, parsed as list.Count is
        // (the count an int, the collection its source), so the Pro builders emit array_length / json_array_length
        // and the facet builder the array-aware .$count modifier of the modules. It used to be PropertyFunction.Length
        // with no source type, the length of a text: PostgreSQL refused length(text[]), SQLite measured the JSON text
        // of the array (an empty or missing array counted as non-empty), and SQL Server answered !Any() with nothing.
        if (method.Arguments.Count == 1)
        {
            var only = method.Arguments[0];
            if (!IsPropertyAccess(only))
                throw new NotSupportedException("Any() must be called on a property collection");

            var prop = ExtractProperty(only);
            var countProp = prop with { Type = typeof(int), Function = PropertyFunction.Count, FunctionSourceType = prop.Type };
            return new ComparisonExpression(countProp, ComparisonOperator.GreaterThan, 0);
        }

        if (method.Arguments.Count != 2)
            throw new ArgumentException("Any method with predicate must have exactly 2 arguments");

        var sourceExpression = method.Arguments[0];
        var predicateExpression = method.Arguments[1];

        if (!IsPropertyAccess(sourceExpression))
            throw new NotSupportedException("Any() must be called on a property collection");

        var collectionProperty = ExtractProperty(sourceExpression);

        // An array or list of classes: the predicate is a filter over the fields of one element.
        if (predicateExpression is LambdaExpression classLambda && IsCollectionOfClasses(collectionProperty.Type))
            return VisitAnyOverClasses(collectionProperty, classLambda);

        if (predicateExpression is LambdaExpression lambda)
        {
            if (lambda.Body is BinaryExpression binaryBody)
            {
                // The form asks whether some item has that value: its comparison is built as "the array contains", so
                // another operator would get the answer for == (r.Value != x read as r.Value == x).
                if (binaryBody.NodeType != ExpressionType.Equal)
                    throw new NotSupportedException(
                        $"Any() over '{collectionProperty.Name}' compares an item property only with ==, not with "
                        + $"'{binaryBody.NodeType}'. For \"no item has that value\" write !{collectionProperty.Name}.Any(r => r.X == value).");

                var left = binaryBody.Left;
                var right = binaryBody.Right;

                QueryExpressions.PropertyInfo? itemProperty = null;
                object? value = null;

                if (left is MemberExpression leftMember && leftMember.Expression == lambda.Parameters[0])
                {
                    itemProperty = new QueryExpressions.PropertyInfo(
                        leftMember.Member.Name, leftMember.Type, _isBaseFieldContext);
                    value = EvaluateExpression(right);
                }
                else if (right is MemberExpression rightMember && rightMember.Expression == lambda.Parameters[0])
                {
                    itemProperty = new QueryExpressions.PropertyInfo(
                        rightMember.Member.Name, rightMember.Type, _isBaseFieldContext);
                    value = EvaluateExpression(left);
                }
                else
                {
                    throw new NotSupportedException("Any() predicate must compare an item property with a value");
                }

                if (value is IRedbListItem listItem)
                {
                    value = listItem.Id;
                }

                var arrayFieldPath = $"{collectionProperty.Name}[].{itemProperty.Name}";
                var arrayProperty = new QueryExpressions.PropertyInfo(
                    arrayFieldPath, itemProperty.Type, _isBaseFieldContext);

                // For nested fields (like Roles[].Value), use Equal instead of ArrayContains
                // The path already contains [] so SQL will handle array iteration
                return new ComparisonExpression(arrayProperty, ComparisonOperator.Equal, value);
            }
            else
            {
                throw new NotSupportedException("Any() predicate must be a comparison expression");
            }
        }

        throw new NotSupportedException("Any() must have a lambda predicate");
    }

    /// <summary>
    /// True for an array or list whose element is a class stored field by field: not a text, a simple value, a list
    /// item or an object reference (those have their own Any forms).
    /// </summary>
    private static bool IsCollectionOfClasses(Type collectionType)
    {
        var element = collectionType.IsArray
            ? collectionType.GetElementType()
            : collectionType.IsGenericType && collectionType.GetGenericArguments().Length == 1
                ? collectionType.GetGenericArguments()[0]
                : null;
        if (element == null || !element.IsClass || element == typeof(string) || element == typeof(byte[]))
            return false;
        if (typeof(IRedbListItem).IsAssignableFrom(element) || typeof(IRedbObject).IsAssignableFrom(element))
            return false;
        return true;
    }

    /// <summary>
    /// <c>p.Rows.Any(r =&gt; ...)</c> over an array of classes: the predicate is parsed as a filter over the fields of
    /// the element, and its paths are placed under the collection (<c>r.Kind</c> becomes <c>Rows[].Kind</c>). The
    /// conditions are comparisons, null checks, Contains of a list of values, and &amp;&amp;, || and ! of those; every
    /// one is asked of the same element. A predicate that reads the outer object is refused.
    /// </summary>
    private FilterExpression VisitAnyOverClasses(QueryExpressions.PropertyInfo collection, LambdaExpression lambda)
    {
        var element = lambda.Parameters[0];
        var outer = new OtherParameterFinder(element);
        outer.Visit(lambda.Body);
        if (outer.Found)
            throw new NotSupportedException(
                $"Any() over '{collection.Name}': the condition reads only the fields of the element; it reads another value of the query here.");

        var inner = VisitExpression(lambda.Body);
        var prefix = collection.Name + "[].";
        return new ArrayElementAnyExpression(collection, UnderCollection(inner, prefix, collection.Name));
    }

    private static FilterExpression UnderCollection(FilterExpression filter, string prefix, string collection) => filter switch
    {
        ComparisonExpression { LeftExpression: null, RightExpression: null } c when c.Property.Name is not ("__constant" or "__computed")
            => c with { Property = c.Property with { Name = prefix + c.Property.Name } },
        NullCheckExpression n => n with { Property = n.Property with { Name = prefix + n.Property.Name } },
        InExpression i => i with { Property = i.Property with { Name = prefix + i.Property.Name } },
        LogicalExpression l => l with { Operands = l.Operands.Select(o => UnderCollection(o, prefix, collection)).ToList() },
        _ => throw new NotSupportedException(
            $"Any() over '{collection}': a condition on a field of the element compares it with a value, checks it for null or " +
            "takes Contains of a list, joined with &&, || or !; this one does something else.")
    };

    private sealed class OtherParameterFinder(ParameterExpression element) : ExpressionVisitor
    {
        public bool Found { get; private set; }

        protected override Expression VisitParameter(ParameterExpression node)
        {
            if (node != element) Found = true;
            return node;
        }
    }

    /// <summary>
    /// Collection.Contains visitor.
    /// </summary>
    protected virtual FilterExpression VisitCollectionContains(MethodCallExpression method)
    {
        if (method.Arguments.Count != 1)
            throw new ArgumentException("Collection Contains method must have exactly 1 argument");

        var collectionExpression = method.Object!;
        var valueExpression = method.Arguments[0];

        if (IsPropertyAccess(valueExpression))
        {
            var property = ExtractProperty(valueExpression);
            var values = EvaluateExpression(collectionExpression);

            if (values is System.Collections.IEnumerable enumerable)
                return InListExpression(property, enumerable);
            else if (values == null)
                throw NullContainsList(collectionExpression);
            else
            {
                throw new ArgumentException("Collection expression must evaluate to IEnumerable");
            }
        }
        else if (IsPropertyAccess(collectionExpression))
        {
            var arrayProperty = ExtractProperty(collectionExpression);
            var value = EvaluateExpression(valueExpression);
            if (value is IRedbListItem listItem) value = listItem.Id;
            return new ComparisonExpression(arrayProperty, ComparisonOperator.ArrayContains, value);
        }
        else
        {
            throw new NotSupportedException("Unsupported Contains expression structure");
        }
    }

    #endregion

    #region Dictionary Methods

    /// <summary>
    /// Dictionary.ContainsKey visitor.
    /// </summary>
    protected virtual FilterExpression VisitDictionaryContainsKey(MethodCallExpression method)
    {
        string dictionaryPath;
        if (method.Object is MemberExpression dictMember)
        {
            var (path, _) = BuildPropertyPath(dictMember);
            dictionaryPath = path;
        }
        else
        {
            throw new NotSupportedException(UnsupportedFieldPathMessage(method.Object!));
        }
        
        var keyValue = EvaluateExpression(method.Arguments[0]);
        var keyType = method.Arguments[0].Type;
        var serializedKey = RedbKeySerializer.SerializeObject(keyValue!, keyType);
        var propertyPath = $"{dictionaryPath}.ContainsKey";
        
        var property = new QueryExpressions.PropertyInfo(propertyPath, typeof(string), _isBaseFieldContext);
        return new ComparisonExpression(property, ComparisonOperator.Equal, serializedKey);
    }

    protected bool IsDictionaryType(Type? type)
    {
        if (type == null) return false;
        if (!type.IsGenericType) return false;
        var genericDef = type.GetGenericTypeDefinition();
        return genericDef == typeof(Dictionary<,>) || genericDef == typeof(IDictionary<,>);
    }

    #endregion

    #region Arithmetic & Functions

    protected bool IsArithmeticExpression(BinaryExpression binary)
    {
        return binary.NodeType is 
            ExpressionType.Add or 
            ExpressionType.Subtract or 
            ExpressionType.Multiply or 
            ExpressionType.Divide or 
            ExpressionType.Modulo;
    }
    
    protected ValueExpression CreateArithmeticExpression(BinaryExpression binary)
    {
        var op = binary.NodeType switch
        {
            ExpressionType.Add => ArithmeticOperator.Add,
            ExpressionType.Subtract => ArithmeticOperator.Subtract,
            ExpressionType.Multiply => ArithmeticOperator.Multiply,
            ExpressionType.Divide => ArithmeticOperator.Divide,
            ExpressionType.Modulo => ArithmeticOperator.Modulo,
            _ => throw new NotSupportedException($"Arithmetic operator {binary.NodeType} is not supported")
        };
        
        var left = ExtractValueExpression(binary.Left);
        var right = ExtractValueExpression(binary.Right);
        return new ArithmeticExpression(left, op, right);
    }

    /// <summary>
    /// Builds a <see cref="CoalesceExpression"/> from a chain of <c>??</c> operators.
    /// C# parses <c>a ?? b ?? c</c> right-associatively as <c>a ?? (b ?? c)</c>; this helper
    /// flattens that into a single n-ary node <c>[a, b, c]</c> so the downstream SQL emitter
    /// produces <c>COALESCE(a, b, c)</c> instead of <c>COALESCE(a, COALESCE(b, c))</c>.
    /// </summary>
    protected ValueExpression CreateCoalesceExpression(BinaryExpression binary)
    {
        var args = new List<ValueExpression>();
        void Flatten(Expression node)
        {
            if (node is BinaryExpression be && be.NodeType == ExpressionType.Coalesce)
            {
                Flatten(be.Left);
                Flatten(be.Right);
            }
            else
            {
                args.Add(ExtractValueExpression(node));
            }
        }
        Flatten(binary);
        return new CoalesceExpression(args);
    }

    /// <summary>
    /// Builds a <see cref="ConditionalValueExpression"/> from a C# ternary <c>?:</c>.
    /// Test is parsed as a full boolean <see cref="FilterExpression"/> via <see cref="VisitExpression"/>;
    /// IfTrue / IfFalse are parsed as value expressions via <see cref="ExtractValueExpression"/>.
    /// </summary>
    protected ValueExpression CreateConditionalValueExpression(System.Linq.Expressions.ConditionalExpression cond)
    {
        var test = VisitExpression(cond.Test);
        var ifTrue = ExtractValueExpression(cond.IfTrue);
        var ifFalse = ExtractValueExpression(cond.IfFalse);
        return new ConditionalValueExpression(test, ifTrue, ifFalse);
    }
    
    /// <summary>
    /// Recursively extract ValueExpression from any Expression.
    /// </summary>
    protected ValueExpression ExtractValueExpression(Expression expression)
    {
        return expression switch
        {
            BinaryExpression binary when IsArithmeticExpression(binary) =>
                CreateArithmeticExpression(binary),

            // x ?? y — Coalesce operator (binary, right-associative chained into n-ary)
            BinaryExpression binary when binary.NodeType == ExpressionType.Coalesce =>
                CreateCoalesceExpression(binary),

            // C# ternary: cond ? a : b
            System.Linq.Expressions.ConditionalExpression cond =>
                CreateConditionalValueExpression(cond),
            
            UnaryExpression unary when unary.NodeType == ExpressionType.Convert =>
                ExtractValueExpression(unary.Operand),
            
            MethodCallExpression method when IsCustomFunctionCall(method) =>
                CreateCustomFunctionExpression(method),
            
            MethodCallExpression method when IsProFunctionCall(method) =>
                CreateFunctionCallExpression(method),
            
            MemberExpression member when IsDateTimePropertyAccess(member) =>
                CreateDateTimeFunctionExpression(member),
            
            MemberExpression member when member.Member.Name == "Length" && 
                                         member.Expression is MethodCallExpression innerMethod &&
                                         IsProFunctionCall(innerMethod) =>
                new FunctionCallExpression(PropertyFunction.Length, CreateFunctionCallExpression(innerMethod)),

            // arr.Length inside an arithmetic/function chain (ArrayLength is array-only).
            UnaryExpression unaryArr when unaryArr.NodeType == ExpressionType.ArrayLength &&
                                          unaryArr.Operand is MemberExpression arrMember =>
                new FunctionCallExpression(
                    PropertyFunction.Count,
                    new PropertyValueExpression(ExtractPropertyFromMember(arrMember))),
            
            MemberExpression member when (member.Member is System.Reflection.PropertyInfo || 
                                          member.Member is System.Reflection.FieldInfo) &&
                                         ReferencesLambdaParameter(member) =>
                new PropertyValueExpression(ExtractPropertyFromMember(member)),
            
            ConstantExpression constant =>
                new ConstantValueExpression(constant.Value, constant.Type),
            
            MemberExpression member when !ReferencesLambdaParameter(member) =>
                new ConstantValueExpression(EvaluateExpression(member), member.Type),
            
            _ => throw new NotSupportedException($"Cannot extract ValueExpression from {expression.NodeType}: {expression}")
        };
    }

    protected bool IsProFunctionCall(MethodCallExpression method)
    {
        var name = method.Method.Name;
        var declaringType = method.Method.DeclaringType;
        
        if (declaringType == typeof(string))
        {
            return name is "ToLower" or "ToLowerInvariant" or 
                          "ToUpper" or "ToUpperInvariant" or 
                          "Trim" or "TrimStart" or "TrimEnd" or
                          "Substring" or "Replace" or "IndexOf" or
                          "PadLeft" or "PadRight";
        }
        
        if (declaringType == typeof(Math))
        {
            return name is "Abs" or "Round" or "Floor" or "Ceiling" or "Truncate"
                        or "Sqrt" or "Sign" or "Exp" or "Log" or "Log10" or "Pow";
        }

        if (declaringType == typeof(DateTime) || declaringType == typeof(DateTimeOffset))
        {
            // Instance arithmetic methods AddDays/AddYears/AddMonths/AddHours/AddMinutes/AddSeconds.
            return name is "AddDays" or "AddYears" or "AddMonths"
                        or "AddHours" or "AddMinutes" or "AddSeconds";
        }

        if (declaringType == typeof(System.Text.RegularExpressions.Regex))
        {
            // Regex.Replace(input, pattern, replacement) — static; returns string.
            return name == "Replace";
        }
        
        return false;
    }
    
    protected bool IsCustomFunctionCall(MethodCallExpression method)
    {
        return method.Method.DeclaringType?.FullName == "redb.Core.Query.Sql" &&
               method.Method.Name == "Function";
    }
    
    protected ValueExpression CreateCustomFunctionExpression(MethodCallExpression method)
    {
        var funcNameExpr = method.Arguments[0];
        var funcName = (string)EvaluateExpression(funcNameExpr)!;
        
        var argsExpr = method.Arguments[1];
        var arguments = new List<ValueExpression>();
        
        if (argsExpr is NewArrayExpression newArrayExpr)
        {
            foreach (var argExpr in newArrayExpr.Expressions)
            {
                arguments.Add(ExtractValueExpression(argExpr));
            }
        }
        else
        {
            throw new NotSupportedException(
                $"Sql.Function arguments must be inline (not a variable). Got: {argsExpr.NodeType} ({argsExpr.GetType().Name})");
        }
        
        return new CustomFunctionExpression(funcName, arguments);
    }
    
    protected ValueExpression CreateFunctionCallExpression(MethodCallExpression method)
    {
        var name = method.Method.Name;
        var declaringType = method.Method.DeclaringType;
        
        PropertyFunction func;
        ValueExpression argument;
        
        if (declaringType == typeof(string))
        {
            // Multi-arg string functions (Substring/Replace/IndexOf/PadLeft/PadRight)
            // use MultiArgFunctionCallExpression and handle index translation here.
            if (name is "Substring" or "Replace" or "IndexOf" or "PadLeft" or "PadRight")
            {
                return CreateMultiArgFunctionCallExpression(method);
            }

            func = name switch
            {
                "ToLower" or "ToLowerInvariant" => PropertyFunction.ToLower,
                "ToUpper" or "ToUpperInvariant" => PropertyFunction.ToUpper,
                "Trim" => PropertyFunction.Trim,
                "TrimStart" => PropertyFunction.TrimStart,
                "TrimEnd" => PropertyFunction.TrimEnd,
                _ => throw new NotSupportedException($"String method {name} is not supported")
            };
            argument = ExtractValueExpression(method.Object!);
        }
        else if (declaringType == typeof(Math))
        {
            // Multi-arg Math overloads dispatch to MultiArgFunctionCallExpression
            // (Math is static, so method.Object is null — these are handled
            // separately below in CreateMultiArgFunctionCallExpression).
            if (name == "Pow" || name == "Log10"
             || (name == "Log"   && method.Arguments.Count == 2)
             || (name == "Round" && method.Arguments.Count == 2))
            {
                return CreateMultiArgFunctionCallExpression(method);
            }

            func = name switch
            {
                "Abs"      => PropertyFunction.Abs,
                "Round"    => PropertyFunction.Round,
                "Floor"    => PropertyFunction.Floor,
                "Ceiling"  => PropertyFunction.Ceiling,
                "Truncate" => PropertyFunction.Floor,
                "Sqrt"     => PropertyFunction.Sqrt,
                "Sign"     => PropertyFunction.Sign,
                "Exp"      => PropertyFunction.Exp,
                "Log"      => PropertyFunction.Log,    // 1-arg: natural log
                _ => throw new NotSupportedException($"Math method {name} is not supported")
            };
            argument = ExtractValueExpression(method.Arguments[0]);
        }
        else if (declaringType == typeof(DateTime) || declaringType == typeof(DateTimeOffset))
        {
            // All DateTime AddX methods are 2-arg in our AST [date, n] -> dispatch to MultiArg.
            return CreateMultiArgFunctionCallExpression(method);
        }
        else if (declaringType == typeof(System.Text.RegularExpressions.Regex))
        {
            // Regex.Replace -> MultiArg with 3 args (static method, no receiver).
            return CreateMultiArgFunctionCallExpression(method);
        }
        else
        {
            throw new NotSupportedException($"Method {declaringType?.Name}.{name} is not supported");
        }
        
        return new FunctionCallExpression(func, argument);
    }

    /// <summary>
    /// Builds a <see cref="MultiArgFunctionCallExpression"/> for the multi-arg string
    /// functions <c>Substring/Replace/IndexOf/PadLeft/PadRight</c>. Performs index
    /// translation so the same AST works on both tiers (Free PVT and Pro):
    /// <list type="bullet">
    /// <item>C# <c>string.Substring(start[, length])</c> is 0-based; SQL <c>SUBSTRING</c>
    /// is 1-based -> the <c>start</c> argument is wrapped in <c>start + 1</c>.</item>
    /// <item>C# <c>string.IndexOf(needle)</c> returns -1 for not-found; SQL <c>POSITION</c>
    /// returns 0 -> the whole call is wrapped in <c>(POSITION(...) - 1)</c>.</item>
    /// </list>
    /// </summary>
    protected ValueExpression CreateMultiArgFunctionCallExpression(MethodCallExpression method)
    {
        var name = method.Method.Name;
        var declaringType = method.Method.DeclaringType;

        // DateTime.AddX(n) — instance call: receiver is the date, single arg is the delta.
        if (declaringType == typeof(DateTime) || declaringType == typeof(DateTimeOffset))
        {
            var fn = name switch
            {
                "AddDays"    => PropertyFunction.AddDays,
                "AddYears"   => PropertyFunction.AddYears,
                "AddMonths"  => PropertyFunction.AddMonths,
                "AddHours"   => PropertyFunction.AddHours,
                "AddMinutes" => PropertyFunction.AddMinutes,
                "AddSeconds" => PropertyFunction.AddSeconds,
                _ => throw new NotSupportedException($"DateTime method {name} is not supported.")
            };
            return new MultiArgFunctionCallExpression(fn, new List<ValueExpression>
            {
                ExtractValueExpression(method.Object!),
                ExtractValueExpression(method.Arguments[0]),
            });
        }

        // Regex.Replace(input, pattern, replacement) — static; ignore optional flags overloads.
        if (declaringType == typeof(System.Text.RegularExpressions.Regex) && name == "Replace")
        {
            if (method.Arguments.Count < 3)
                throw new NotSupportedException("Regex.Replace requires (input, pattern, replacement).");
            return new MultiArgFunctionCallExpression(PropertyFunction.RegexReplace, new List<ValueExpression>
            {
                ExtractValueExpression(method.Arguments[0]), // input
                ExtractValueExpression(method.Arguments[1]), // pattern
                ExtractValueExpression(method.Arguments[2]), // replacement
            });
        }

        // Math.* are static — method.Object is null. Build args directly from method.Arguments.
        if (declaringType == typeof(Math))
        {
            switch (name)
            {
                case "Pow":
                    // Math.Pow(x, y) -> POWER(x, y)
                    return new MultiArgFunctionCallExpression(PropertyFunction.Pow, new List<ValueExpression>
                    {
                        ExtractValueExpression(method.Arguments[0]),
                        ExtractValueExpression(method.Arguments[1]),
                    });
                case "Log":
                    // C# Math.Log(value, base); PG LOG(base, value) — argument SWAP at parse time.
                    return new MultiArgFunctionCallExpression(PropertyFunction.LogBase, new List<ValueExpression>
                    {
                        ExtractValueExpression(method.Arguments[1]), // base
                        ExtractValueExpression(method.Arguments[0]), // value
                    });
                case "Log10":
                    // Math.Log10(x) -> LOG(10, x). Synthesize base=10 constant.
                    return new MultiArgFunctionCallExpression(PropertyFunction.LogBase, new List<ValueExpression>
                    {
                        new ConstantValueExpression(10.0, typeof(double)),
                        ExtractValueExpression(method.Arguments[0]),
                    });
                case "Round":
                    // Math.Round(value, digits) -> ROUND(value, digits). 1-arg form goes through the
                    // single-arg FunctionCallExpression path (PropertyFunction.Round).
                    return new MultiArgFunctionCallExpression(PropertyFunction.Round, new List<ValueExpression>
                    {
                        ExtractValueExpression(method.Arguments[0]),
                        ExtractValueExpression(method.Arguments[1]),
                    });
                default:
                    throw new NotSupportedException($"Multi-arg Math method {name} is not supported.");
            }
        }

        var receiver = ExtractValueExpression(method.Object!);
        var args = new List<ValueExpression> { receiver };

        switch (name)
        {
            case "Substring":
            {
                // s.Substring(start) | s.Substring(start, length)
                var start = ExtractValueExpression(method.Arguments[0]);
                args.Add(new ArithmeticExpression(start, ArithmeticOperator.Add, new ConstantValueExpression(1, typeof(int))));
                if (method.Arguments.Count == 2)
                    args.Add(ExtractValueExpression(method.Arguments[1]));
                return new MultiArgFunctionCallExpression(PropertyFunction.Substring, args);
            }
            case "Replace":
            {
                // s.Replace(oldValue, newValue) — string-only overload supported
                if (method.Arguments.Count != 2)
                    throw new NotSupportedException("Only string.Replace(oldValue, newValue) is supported.");
                args.Add(ExtractValueExpression(method.Arguments[0]));
                args.Add(ExtractValueExpression(method.Arguments[1]));
                return new MultiArgFunctionCallExpression(PropertyFunction.Replace, args);
            }
            case "IndexOf":
            {
                // s.IndexOf(needle) — wrap with `- 1` to map POSITION(1-based, 0=miss) to C# semantics.
                if (method.Arguments.Count != 1)
                    throw new NotSupportedException("Only string.IndexOf(value) (single argument) is supported.");
                args.Add(ExtractValueExpression(method.Arguments[0]));
                var inner = new MultiArgFunctionCallExpression(PropertyFunction.IndexOf, args);
                return new ArithmeticExpression(inner, ArithmeticOperator.Subtract, new ConstantValueExpression(1, typeof(int)));
            }
            case "PadLeft":
            case "PadRight":
            {
                // s.PadLeft(width) | s.PadLeft(width, padChar)
                args.Add(ExtractValueExpression(method.Arguments[0]));
                if (method.Arguments.Count == 2)
                {
                    // PadChar (char) — coerce to single-char string so PG LPAD/RPAD accept it.
                    var padArg = method.Arguments[1];
                    if (padArg is ConstantExpression ce && ce.Value is char ch)
                        args.Add(new ConstantValueExpression(ch.ToString(), typeof(string)));
                    else
                        args.Add(ExtractValueExpression(padArg));
                }
                var fn = name == "PadLeft" ? PropertyFunction.PadLeft : PropertyFunction.PadRight;
                return new MultiArgFunctionCallExpression(fn, args);
            }
            default:
                throw new NotSupportedException($"Multi-arg string method {name} is not supported.");
        }
    }

    protected bool IsDateTimePropertyAccess(MemberExpression member)
    {
        var exprType = member.Expression?.Type;
        
        if (exprType != typeof(DateTime) && 
            exprType != typeof(DateTime?) &&
            exprType != typeof(DateTimeOffset) &&
            exprType != typeof(DateTimeOffset?))
            return false;
        
        return member.Member.Name is "Year" or "Month" or "Day" or 
                                     "Hour" or "Minute" or "Second" or
                                     "DayOfWeek" or "DayOfYear";
    }
    
    protected ValueExpression CreateDateTimeFunctionExpression(MemberExpression member)
    {
        var func = member.Member.Name switch
        {
            "Year" => PropertyFunction.Year,
            "Month" => PropertyFunction.Month,
            "Day" => PropertyFunction.Day,
            "Hour" => PropertyFunction.Hour,
            "Minute" => PropertyFunction.Minute,
            "Second" => PropertyFunction.Second,
            "DayOfWeek" => PropertyFunction.DayOfWeek,
            "DayOfYear" => PropertyFunction.DayOfYear,
            _ => throw new NotSupportedException($"DateTime property {member.Member.Name} is not supported")
        };
        
        var argument = ExtractValueExpression(member.Expression!);
        return new FunctionCallExpression(func, argument);
    }

    #endregion

    #region Property Extraction

    /// <summary>
    /// Check if expression references lambda parameter.
    /// </summary>
    protected bool ReferencesLambdaParameter(Expression? expr)
    {
        while (expr != null)
        {
            if (expr is ParameterExpression)
                return true;
            if (expr is MemberExpression member)
                expr = member.Expression;
            else if (expr is UnaryExpression unary)
                expr = unary.Operand;
            else
                break;
        }
        return false;
    }

    /// <summary>
    /// Extract property and value from binary expression.
    /// </summary>
    protected (QueryExpressions.PropertyInfo Property, object? Value) ExtractPropertyAndValue(BinaryExpression binary)
    {
        if (IsPropertyAccess(binary.Left))
        {
            var property = ExtractProperty(binary.Left);
            var value = EvaluateExpression(binary.Right);
            return (property, value);
        }
        else if (IsPropertyAccess(binary.Right))
        {
            var property = ExtractProperty(binary.Right);
            var value = EvaluateExpression(binary.Left);
            return (property, value);
        }
        else
        {
            throw new NotSupportedException("At least one side of comparison must be a property access");
        }
    }

    /// <summary>
    /// Check if expression is property access.
    /// </summary>
    protected bool IsPropertyAccess(Expression expression)
    {
        if (expression is MemberExpression member && member.Member is System.Reflection.PropertyInfo)
            return true;
        
        if (expression is MethodCallExpression methodCall &&
            methodCall.Method.Name == "get_Item" &&
            IsDictionaryType(methodCall.Object?.Type))
            return true;

        if (TryElementByIndex(expression, out _, out _))
            return true;

        return false;
    }

    /// <summary>
    /// Whether a filter reads an element of an array or a list of the queried object by its index (<c>Tags[0] == v</c>,
    /// <c>Contacts[0].Value == v</c>). The base parser refuses it with the field path message; redb Pro reads it.
    /// </summary>
    protected virtual bool ReadsElementsByIndex => false;

    /// <summary>
    /// An element of an array (<c>Items[0]</c>, an ArrayIndex node) or of a list (<c>Parts[0]</c>, get_Item with an int)
    /// whose collection is a field. Only when <see cref="ReadsElementsByIndex"/>; an element of something that is not a
    /// field (<c>Items[0][1]</c>) is not one, and the caller refuses it as before.
    /// </summary>
    private bool TryElementByIndex(Expression? expression, out MemberExpression collection, out Expression index)
    {
        collection = null!;
        index = null!;
        if (!ReadsElementsByIndex)
            return false;
        switch (expression)
        {
            case BinaryExpression { NodeType: ExpressionType.ArrayIndex, Left: MemberExpression array } arrayIndex:
                collection = array;
                index = arrayIndex.Right;
                return true;
            case MethodCallExpression { Method.Name: "get_Item", Object: MemberExpression list } call
                when call.Arguments.Count == 1 && call.Arguments[0].Type == typeof(int) && !IsDictionaryType(list.Type)
                    && list.Type.GetInterfaces().Any(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IList<>)):
                collection = list;
                index = call.Arguments[0];
                return true;
            default:
                return false;
        }
    }

    /// <summary>
    /// The path of an element by index: <c>Items[0]</c>. It is stored as a dictionary entry is, the index in the place
    /// of the key, so it is resolved and read as one. The collection is a field of the queried object itself, and at
    /// most one field of the element follows (<paramref name="fieldsAfter"/>): the resolver reads an entry or an element
    /// of a top-level field and one field of its value, and anything else used to get, and keeps, the field path
    /// message. The index is a constant or a value of the caller, not negative.
    /// </summary>
    private string ElementPath(MemberExpression collection, Expression index, Expression path, int fieldsAfter)
    {
        var owner = collection.Expression;
        while (owner is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked or ExpressionType.TypeAs } conversion)
            owner = conversion.Operand;
        // An element that is a list item or an object reference is not read by index (Statuses[0].Value): the resolver
        // has no field of such an element, and the refusal is this message, not a late "Failed to resolve".
        var elementType = collection.Type.IsArray
            ? collection.Type.GetElementType()
            : collection.Type.GetGenericArguments().FirstOrDefault();
        var referenceElement = elementType != null && (typeof(IRedbListItem).IsAssignableFrom(elementType)
            || typeof(IRedbObject).IsAssignableFrom(elementType));
        if (fieldsAfter > 1 || referenceElement || collection.Member is not System.Reflection.PropertyInfo
            || owner is not ParameterExpression || ReadsParameter(index))
            throw new NotSupportedException(UnsupportedFieldPathMessage(path));

        if (EvaluateExpression(index) is not int position)
            throw new NotSupportedException(UnsupportedFieldPathMessage(path));
        if (position < 0)
            throw new NotSupportedException(
                $"A query cannot read '{path}': the index of an element is not negative, and {position} is.");
        return $"{collection.Member.Name}[{position.ToString(System.Globalization.CultureInfo.InvariantCulture)}]";
    }

    /// <summary>
    /// The shapes <see cref="ExtractProperty"/> reads as a field reference: a property, a dictionary indexer, and the
    /// string functions ToLower, ToUpper and Trim over one of those. Whether the path inside is a chain of fields of
    /// the queried object is ExtractProperty's check, which refuses it otherwise.
    /// </summary>
    protected bool IsPropertyPathShape(Expression expression) => expression switch
    {
        MemberExpression { Member: System.Reflection.PropertyInfo } => true,
        MethodCallExpression { Method.Name: "get_Item" } call when IsDictionaryType(call.Object?.Type) => true,
        _ when TryElementByIndex(expression, out _, out _) => true,
        MethodCallExpression { Object: { } inner } call when call.Method.DeclaringType == typeof(string)
            && call.Method.Name is "ToLower" or "ToLowerInvariant" or "ToUpper" or "ToUpperInvariant"
                or "Trim" or "TrimStart" or "TrimEnd"
            => IsPropertyPathShape(inner),
        _ => false
    };

    /// <summary>
    /// Extract property info from expression.
    /// Supports: property access, Dictionary indexer, string functions (ToLower, ToUpper, Trim).
    /// </summary>
    protected QueryExpressions.PropertyInfo ExtractProperty(Expression expression)
    {
        if (expression is MethodCallExpression methodCall && 
            methodCall.Method.Name == "get_Item" &&
            IsDictionaryType(methodCall.Object?.Type))
        {
            return ExtractDictionaryIndexerProperty(methodCall);
        }

        // An element of an array or a list by index, itself the value: Tags[0] == "x".
        if (TryElementByIndex(expression, out var elementCollection, out var elementIndex))
            return new QueryExpressions.PropertyInfo(
                ElementPath(elementCollection, elementIndex, expression, fieldsAfter: 0), expression.Type, _isBaseFieldContext);

        // Support chain calls: property.ToLower(), property.ToUpper(), property.Trim()
        if (expression is MethodCallExpression stringMethodCall && 
            stringMethodCall.Method.DeclaringType == typeof(string) &&
            stringMethodCall.Object != null)
        {
            var func = stringMethodCall.Method.Name switch
            {
                "ToLower" or "ToLowerInvariant" => PropertyFunction.ToLower,
                "ToUpper" or "ToUpperInvariant" => PropertyFunction.ToUpper,
                "Trim" => PropertyFunction.Trim,
                "TrimStart" => PropertyFunction.TrimStart,
                "TrimEnd" => PropertyFunction.TrimEnd,
                _ => (PropertyFunction?)null
            };
            
            if (func.HasValue)
            {
                // Recursively extract property from inner expression
                var innerProperty = ExtractProperty(stringMethodCall.Object);
                return new QueryExpressions.PropertyInfo(innerProperty.Name, typeof(string), innerProperty.IsBaseField, func.Value);
            }
        }
        
        if (expression is MemberExpression member && member.Member is System.Reflection.PropertyInfo propInfo)
        {
            var (fullPath, function) = BuildPropertyPath(member);
            Type? sourceType = (function == PropertyFunction.Length || function == PropertyFunction.Count)
                ? member.Expression?.Type
                : null;
            return new QueryExpressions.PropertyInfo(fullPath, propInfo.PropertyType, _isBaseFieldContext, function, sourceType);
        }

        throw new NotSupportedException(UnsupportedFieldPathMessage(expression));
    }
    
    /// <summary>
    /// Extract property from Dictionary indexer.
    /// </summary>
    protected QueryExpressions.PropertyInfo ExtractDictionaryIndexerProperty(MethodCallExpression methodCall)
    {
        string dictionaryPath;
        if (methodCall.Object is MemberExpression dictMember)
        {
            var (path, _) = BuildPropertyPath(dictMember);
            dictionaryPath = path;
        }
        else
        {
            throw new NotSupportedException(UnsupportedFieldPathMessage(methodCall.Object!));
        }
        
        var keyValue = EvaluateExpression(methodCall.Arguments[0]);
        var keyType = methodCall.Arguments[0].Type;
        var keyString = RedbKeySerializer.SerializeObject(keyValue!, keyType);
        var fullPath = $"{dictionaryPath}[{keyString}]";
        
        var dictType = methodCall.Object!.Type;
        var valueType = dictType.GetGenericArguments()[1];
        
        return new QueryExpressions.PropertyInfo(fullPath, valueType, _isBaseFieldContext);
    }
    
    /// <summary>
    /// Extract PropertyInfo from MemberExpression.
    /// </summary>
    protected QueryExpressions.PropertyInfo ExtractPropertyFromMember(MemberExpression member)
    {
        var memberType = member.Member switch
        {
            System.Reflection.PropertyInfo p => p.PropertyType,
            System.Reflection.FieldInfo f => f.FieldType,
            _ => typeof(object)
        };
        
        var (fullPath, function) = BuildPropertyPath(member);
        Type? sourceType = (function == PropertyFunction.Length || function == PropertyFunction.Count)
            ? member.Expression?.Type
            : null;
        return new QueryExpressions.PropertyInfo(fullPath, memberType, _isBaseFieldContext, function, sourceType);
    }

    /// <summary>
    /// A field path of a filter starts at the object of the query (a lambda parameter, also behind a cast). Anything
    /// else at the start - an array or list element by index, a method call, a value of the caller - is refused: the
    /// walk used to stop there and keep the tail, so Items[0].Name was read as the field Name of the object itself.
    /// </summary>
    private static void EnsurePathStartsAtQueryObject(Expression? start, Expression path)
    {
        var root = start;
        while (root is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked or ExpressionType.TypeAs } conversion)
            root = conversion.Operand;
        if (root is ParameterExpression)
            return;

        throw new NotSupportedException(UnsupportedFieldPathMessage(path));
    }

    /// <summary>The one wording for a path that is not a chain of fields of the queried object, see <see cref="FieldPathRefusal"/>.</summary>
    internal static string UnsupportedFieldPathMessage(Expression path) => FieldPathRefusal.Message(path.ToString());

    /// <summary>
    /// Build property path from member expression chain.
    /// Handles nested properties, Length, Count, Dictionary indexers.
    /// </summary>
    protected (string Path, PropertyFunction? Function) BuildPropertyPath(MemberExpression memberExpression)
    {
        var pathParts = new List<string>();
        var current = memberExpression;
        PropertyFunction? function = null;

        while (current != null && current.Member is System.Reflection.PropertyInfo)
        {
            var memberName = current.Member.Name;

            // .Value/.HasValue on Nullable<T> are C# accessors, not fields: the path is the one of the nullable they are
            // read from (a field, or a dictionary entry: Scores["a"].Value, whose path used to come out empty).
            if ((memberName == "Value" || memberName == "HasValue") && IsNullableAccessor(current))
            {
                // the accessor adds no part
            }
            // Length and Count of a string, an array or a collection are functions; a field of the object of that name is
            // a field. Every member called Count or Length used to be taken for the function, and a filter on such a
            // field failed.
            else if (memberName == "Length" && IsSizeOf(current, collection: false))
            {
                function = PropertyFunction.Length;
            }
            else if (memberName == "Count" && IsSizeOf(current, collection: true))
            {
                function = PropertyFunction.Count;
            }
            else
            {
                pathParts.Add(memberName);
            }
            
            if (current.Expression is MemberExpression parentMember)
            {
                current = parentMember;
            }
            else if (current.Expression is MethodCallExpression methodCall &&
                     methodCall.Method.Name == "get_Item" &&
                     IsDictionaryType(methodCall.Object?.Type))
            {
                string dictionaryPath;
                if (methodCall.Object is MemberExpression dictMember)
                {
                    var (dictPath, _) = BuildPropertyPath(dictMember);
                    dictionaryPath = dictPath;
                }
                else
                {
                    // Not a field of the queried object: a made-up path would reach the database and fail there.
                    throw new NotSupportedException(UnsupportedFieldPathMessage(methodCall.Object!));
                }
                
                // The key as it is stored, as for an entry read without a field (ExtractDictionaryIndexerProperty): a
                // tuple, a bool, a DateTime or a double written by ToString() found no entry.
                var keyValue = EvaluateExpression(methodCall.Arguments[0]);
                var keyString = RedbKeySerializer.SerializeObject(keyValue!, methodCall.Arguments[0].Type);

                pathParts.Add($"{dictionaryPath}[{keyString}]");
                break;
            }
            else if (TryElementByIndex(current.Expression, out var collection, out var index))
            {
                // A field of an element by index: Contacts[0].Value. The parts so far are the fields after the element.
                pathParts.Add(ElementPath(collection, index, memberExpression, fieldsAfter: pathParts.Count));
                break;
            }
            else
            {
                // The start of the chain. It is the object of the query, or the part of the path before it would be lost.
                EnsurePathStartsAtQueryObject(current.Expression, memberExpression);
                break;
            }
        }

        // The walk left the loop on a member that is not a property (a field: a captured variable of the caller).
        if (current != null && current.Member is not System.Reflection.PropertyInfo)
            EnsurePathStartsAtQueryObject(current, memberExpression);

        pathParts.Reverse();
        var fullPath = string.Join(".", pathParts);
        
        // Check nesting depth (FREE version limits to 2 levels)
        CheckPathDepth(pathParts.Count, fullPath);
        
        return (fullPath, function);
    }

    /// <summary>
    /// Checks if member expression is a Nullable&lt;T&gt; accessor (.Value or .HasValue).
    /// </summary>
    /// <summary>
    /// Whether a Length (<paramref name="collection"/> false) or Count member is the size of what it is read on: Length
    /// of a string or an array, Count of a collection. Not when the member is a field of a class of the model.
    /// </summary>
    private static bool IsSizeOf(MemberExpression member, bool collection)
    {
        var owner = member.Expression?.Type;
        if (owner == null)
            return false;
        if (!collection)
            return owner == typeof(string) || owner.IsArray;
        return owner != typeof(string) && typeof(System.Collections.IEnumerable).IsAssignableFrom(owner);
    }

    private static bool IsNullableAccessor(MemberExpression member)
    {
        var declaringType = member.Member.DeclaringType;
        return declaringType != null 
            && declaringType.IsGenericType 
            && declaringType.GetGenericTypeDefinition() == typeof(Nullable<>);
    }

    /// <summary>
    /// Evaluate expression to get constant value.
    /// </summary>
    protected object? EvaluateExpression(Expression expression)
    {
        if (expression is ConstantExpression constant)
        {
            return constant.Value;
        }

        var lambda = Expression.Lambda(expression);
        var compiled = lambda.Compile();
        return compiled.DynamicInvoke();
    }

    #endregion
}

