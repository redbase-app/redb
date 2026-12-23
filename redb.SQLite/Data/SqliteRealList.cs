using System;
using System.Collections;
using Microsoft.Data.Sqlite;

namespace redb.SQLite.Data
{
    /// <summary>
    /// A list of values SQLite stores as REAL (a double, a decimal, a date as its Julian day), sent exactly. A list
    /// travels as one JSON array read by <c>json_each</c>, and SQLite reads a double from JSON text one unit in the last
    /// place off for some values, so the list of such a field missed the objects holding them. The elements go as the
    /// 64 bits of their double, which JSON carries as an exact integer, and <see cref="Function"/> turns them back into the
    /// double, once per element of the list.
    /// </summary>
    public static class SqliteRealList
    {
        /// <summary>The function, registered on every connection, from the bits of a double to the double.</summary>
        public const string Function = "redb_real_of_bits";

        /// <summary>The element of a list read by <c>json_each</c>, as the column stores it.</summary>
        public static string Element(IEnumerable values) => IsReal(values) ? $"{Function}(value)" : "value";

        /// <summary>
        /// Whether the list holds a value stored as REAL; such a list goes as bits (<see cref="Bits"/>). The query decides on
        /// the values as written, the parameter carries them normalized: a DateOnly goes as the DateTimeOffset of its
        /// midnight.
        /// </summary>
        internal static bool IsReal(IEnumerable values)
        {
            foreach (var v in values)
                if (v is double or float or decimal or DateTime or DateTimeOffset or DateOnly)
                    return true;
            return false;
        }

        /// <summary>
        /// The bits of the double an element of a REAL list is stored as, null for null. SQLite stores no NaN, and a NaN
        /// is refused as the driver refuses it in a parameter.
        /// </summary>
        internal static long? Bits(object? value) => value switch
        {
            null => null,
            double d when double.IsNaN(d) => throw NoNaN(),
            float f when float.IsNaN(f) => throw NoNaN(),
            double d => BitConverter.DoubleToInt64Bits(d),
            float f => BitConverter.DoubleToInt64Bits(f),
            decimal m => BitConverter.DoubleToInt64Bits((double)m),
            DateTimeOffset dto => BitConverter.DoubleToInt64Bits(SqliteJulian.ToJulian(dto)),
            DateTime dt => BitConverter.DoubleToInt64Bits(SqliteJulian.ToJulian(dt)),
            long or int or short or byte or sbyte or ushort or uint => BitConverter.DoubleToInt64Bits(Convert.ToDouble(value)),
            _ => throw new NotSupportedException(
                $"SQLite cannot take a {value.GetType().Name} value in a list of numbers or dates.")
        };

        private static NotSupportedException NoNaN() => new("SQLite stores no NaN in a REAL column.");

        /// <summary>Registers <see cref="Function"/> on <paramref name="connection"/>: deterministic, NULL for NULL.</summary>
        internal static void Install(SqliteConnection connection) =>
            connection.CreateFunction<long?, double?>(
                Function, bits => bits is { } b ? BitConverter.Int64BitsToDouble(b) : null, isDeterministic: true);
    }
}
