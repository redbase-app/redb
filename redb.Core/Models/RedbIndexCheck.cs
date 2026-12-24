using System;
using System.Collections.Generic;
using System.Linq;

namespace redb.Core.Models
{
    /// <summary>Where an expected index comes from.</summary>
    public enum RedbIndexOrigin
    {
        /// <summary>The base schema every redb database has.</summary>
        Base = 1,

        /// <summary>A Pro module (the indexes of the streams query form), built once at the module step that brings it.</summary>
        ProModule = 2,
    }

    /// <summary>What the check found about one expected index.</summary>
    public enum RedbIndexState
    {
        /// <summary>No index of that name.</summary>
        Missing = 1,

        /// <summary>PostgreSQL: the index exists but is INVALID, left by an interrupted CREATE INDEX CONCURRENTLY.</summary>
        Invalid = 2,

        /// <summary>An index of that name exists with other key columns, included columns or uniqueness. Never changed by the repair.</summary>
        Differs = 3,
    }

    /// <summary>One index the database is expected to have, as a fresh database of this build has it.</summary>
    public sealed class RedbExpectedIndex
    {
        public RedbExpectedIndex(string name, string table, bool isUnique, IReadOnlyList<string> keyColumns,
            IReadOnlyList<string> includedColumns, string createSql, RedbIndexOrigin origin = RedbIndexOrigin.Base)
        {
            Name = name;
            Table = table;
            IsUnique = isUnique;
            KeyColumns = keyColumns;
            IncludedColumns = includedColumns;
            CreateSql = createSql;
            Origin = origin;
        }

        /// <summary>Index name.</summary>
        public string Name { get; }

        /// <summary>Table of the index.</summary>
        public string Table { get; }

        /// <summary>Whether it is unique.</summary>
        public bool IsUnique { get; }

        /// <summary>Key columns in index order, lower case.</summary>
        public IReadOnlyList<string> KeyColumns { get; }

        /// <summary>Included (covered, not keyed) columns, lower case, in no particular order.</summary>
        public IReadOnlyList<string> IncludedColumns { get; }

        /// <summary>The statement that creates it on this provider, as a fresh database of this build has it.</summary>
        public string CreateSql { get; }

        /// <summary>Base schema or a Pro module.</summary>
        public RedbIndexOrigin Origin { get; }

        /// <summary>The same index with another origin.</summary>
        public RedbExpectedIndex WithOrigin(RedbIndexOrigin origin)
            => new(Name, Table, IsUnique, KeyColumns, IncludedColumns, CreateSql, origin);

        /// <summary>
        /// A statement on one line: every run of whitespace outside quoted text ('...', "...", [...]) becomes one space.
        /// The tables keep their statements this way, so line endings of a checkout cannot change them.
        /// </summary>
        public static string OneLine(string sql)
        {
            var sb = new System.Text.StringBuilder(sql.Length);
            char quote = '\0';
            var space = false;
            foreach (var ch in sql.Trim())
            {
                if (quote != '\0')
                {
                    sb.Append(ch);
                    if (ch == quote) quote = '\0';
                    continue;
                }
                if (char.IsWhiteSpace(ch))
                {
                    space = true;
                    continue;
                }
                if (space) { sb.Append(' '); space = false; }
                sb.Append(ch);
                if (ch == '\'' || ch == '"') quote = ch;
                else if (ch == '[') quote = ']';
            }
            return sb.ToString();
        }
    }

    /// <summary>One index as the database has it, read from its catalog for the check.</summary>
    public sealed class RedbIndexShape
    {
        /// <summary>Index name.</summary>
        public string Name { get; set; } = string.Empty;

        /// <summary>Table of the index.</summary>
        public string Table { get; set; } = string.Empty;

        /// <summary>Whether it is unique.</summary>
        public bool IsUnique { get; set; }

        /// <summary>Key columns in index order.</summary>
        public IReadOnlyList<string> KeyColumns { get; set; } = Array.Empty<string>();

        /// <summary>Included columns.</summary>
        public IReadOnlyList<string> IncludedColumns { get; set; } = Array.Empty<string>();

        /// <summary>False only for a PostgreSQL index left INVALID by an interrupted concurrent build.</summary>
        public bool IsValid { get; set; } = true;
    }

    /// <summary>An expected index that is missing, INVALID, or defined otherwise.</summary>
    public sealed class RedbIndexFinding
    {
        public RedbIndexFinding(RedbExpectedIndex expected, RedbIndexState state, RedbIndexShape? actual, string serves)
        {
            Expected = expected;
            State = state;
            Actual = actual;
            Serves = serves;
        }

        /// <summary>The index as this build expects it.</summary>
        public RedbExpectedIndex Expected { get; }

        /// <summary>Missing, Invalid or Differs.</summary>
        public RedbIndexState State { get; }

        /// <summary>The index of that name the database has; null when it is missing.</summary>
        public RedbIndexShape? Actual { get; }

        /// <summary>What the index serves, in a few words: an operator who dropped it on purpose can judge from this.</summary>
        public string Serves { get; }

        /// <summary>Index name.</summary>
        public string Name => Expected.Name;

        /// <summary>One line for a log or a console.</summary>
        public override string ToString()
        {
            var origin = Expected.Origin == RedbIndexOrigin.Base ? "base" : "Pro module";
            var text = $"{Name} on {Expected.Table} ({origin}): {State}";
            if (State == RedbIndexState.Differs && Actual != null)
                text += $" - expected ({string.Join(", ", Expected.KeyColumns)})"
                        + (Expected.IncludedColumns.Count > 0 ? $" INCLUDE ({string.Join(", ", Expected.IncludedColumns)})" : "")
                        + (Expected.IsUnique ? " UNIQUE" : "")
                        + $", found ({string.Join(", ", Actual.KeyColumns)})"
                        + (Actual.IncludedColumns.Count > 0 ? $" INCLUDE ({string.Join(", ", Actual.IncludedColumns)})" : "")
                        + (Actual.IsUnique ? " UNIQUE" : "");
            if (Serves.Length > 0)
                text += $"; serves {Serves}";
            if (State == RedbIndexState.Differs && Actual != null && RedbIndexComparer.DiffersOnlyByDateModify(Expected, Actual))
                text += "; the old shape with _date_modify, rebuilt by sql/maintenance/rebuild_objects_indexes_without_date_modify.sql";
            return text;
        }
    }

    /// <summary>
    /// What <see cref="IRedbService.CheckBaseIndexesAsync"/> found: the expected indexes of the base schema and of the Pro
    /// modules in use that are missing, INVALID or defined otherwise. Indexes the database has beyond these are not
    /// reported: an operator may add his own.
    /// </summary>
    public sealed class RedbIndexReport
    {
        public RedbIndexReport(IReadOnlyList<RedbIndexFinding> findings, int expectedCount)
        {
            Findings = findings;
            ExpectedCount = expectedCount;
        }

        /// <summary>The findings, base indexes first.</summary>
        public IReadOnlyList<RedbIndexFinding> Findings { get; }

        /// <summary>How many indexes were expected.</summary>
        public int ExpectedCount { get; }

        /// <summary>True when every expected index is there as expected.</summary>
        public bool IsClean => Findings.Count == 0;

        /// <summary>The findings the repair acts on: Missing and Invalid.</summary>
        public IEnumerable<RedbIndexFinding> Repairable => Findings.Where(f => f.State != RedbIndexState.Differs);
    }

    /// <summary>
    /// A place in <c>_values</c> that holds more than one row where a unique index allows one: the index, the object, the
    /// structure and how many rows. Found by <see cref="IRedbService.RepairBaseIndexesAsync"/> before it builds.
    /// </summary>
    public sealed record RedbIndexDuplicate(string Index, long ObjectId, long StructureId, long Rows)
    {
        public override string ToString() => $"{Index}: object {ObjectId}, structure {StructureId}, {Rows} rows";
    }

    /// <summary>What <see cref="IRedbService.RepairBaseIndexesAsync"/> did.</summary>
    public sealed class RedbIndexRepairResult
    {
        /// <summary>A result with no duplicate rows found (the constructor of 4.8.0).</summary>
        public RedbIndexRepairResult(IReadOnlyList<string> built, IReadOnlyList<RedbIndexFinding> notBuilt,
            IReadOnlyList<string> statements, string? reason)
            : this(built, notBuilt, statements, reason, null)
        {
        }

        public RedbIndexRepairResult(IReadOnlyList<string> built, IReadOnlyList<RedbIndexFinding> notBuilt,
            IReadOnlyList<string> statements, string? reason, IReadOnlyList<RedbIndexDuplicate>? duplicates)
        {
            Built = built;
            NotBuilt = notBuilt;
            Statements = statements;
            Reason = reason;
            Duplicates = duplicates ?? Array.Empty<RedbIndexDuplicate>();
        }

        /// <summary>
        /// The rows that kept a unique index from being built: for each such index, the places that hold more than one
        /// row (at most 100 per index). The repair deletes nothing; those indexes are in <see cref="NotBuilt"/>.
        /// </summary>
        public IReadOnlyList<RedbIndexDuplicate> Duplicates { get; }

        /// <summary>Names of the indexes built (an INVALID one dropped and built again).</summary>
        public IReadOnlyList<string> Built { get; }

        /// <summary>Repairable findings left as they are (see <see cref="Reason"/>), and every Differs finding.</summary>
        public IReadOnlyList<RedbIndexFinding> NotBuilt { get; }

        /// <summary>
        /// The statements for the indexes not built when the engine cannot build them online (SQL Server editions without
        /// ONLINE index operations): to run in a maintenance window, or again with offline building allowed.
        /// </summary>
        public IReadOnlyList<string> Statements { get; }

        /// <summary>Why repairable findings were not built; null when all were.</summary>
        public string? Reason { get; }
    }

    /// <summary>The comparison of expected indexes with the catalog, shared by every provider.</summary>
    public static class RedbIndexComparer
    {
        /// <summary>
        /// Findings for <paramref name="expected"/> against <paramref name="actual"/>: by name, case-insensitive; column
        /// lists compared case-insensitively, key columns in order, included columns as a set.
        /// </summary>
        public static RedbIndexReport Compare(IReadOnlyList<RedbExpectedIndex> expected, IReadOnlyList<RedbIndexShape> actual)
        {
            var byName = new Dictionary<string, RedbIndexShape>(StringComparer.OrdinalIgnoreCase);
            foreach (var index in actual)
                byName.TryAdd(index.Name, index);

            var findings = new List<RedbIndexFinding>();
            foreach (var index in expected.OrderBy(e => e.Origin).ThenBy(e => e.Table, StringComparer.Ordinal)
                         .ThenBy(e => e.Name, StringComparer.Ordinal))
            {
                var serves = RedbIndexPurpose.Of(index.Name);
                if (!byName.TryGetValue(index.Name, out var found))
                    findings.Add(new RedbIndexFinding(index, RedbIndexState.Missing, null, serves));
                else if (!found.IsValid)
                    findings.Add(new RedbIndexFinding(index, RedbIndexState.Invalid, found, serves));
                else if (!SameShape(index, found))
                    findings.Add(new RedbIndexFinding(index, RedbIndexState.Differs, found, serves));
            }
            return new RedbIndexReport(findings, expected.Count);
        }

        private static bool SameShape(RedbExpectedIndex expected, RedbIndexShape actual)
            => expected.IsUnique == actual.IsUnique
               && string.Equals(expected.Table, actual.Table, StringComparison.OrdinalIgnoreCase)
               && expected.KeyColumns.Select(Norm).SequenceEqual(actual.KeyColumns.Select(Norm))
               && expected.IncludedColumns.Select(Norm).OrderBy(c => c, StringComparer.Ordinal)
                   .SequenceEqual(actual.IncludedColumns.Select(Norm).OrderBy(c => c, StringComparer.Ordinal));

        private static string Norm(string column) => column.Trim().Trim('"', '[', ']').ToLowerInvariant();

        /// <summary>The three _objects indexes that carried _date_modify before the provider scripts dropped it.</summary>
        private static readonly HashSet<string> DateModifyIndexes = new(StringComparer.OrdinalIgnoreCase)
        {
            "IX__objects__parent_id_descendant_lookup",
            "IX__objects__scheme_parent_date_create",
            "IX__objects__scheme_parent_owner",
        };

        /// <summary>
        /// True for one of <see cref="DateModifyIndexes"/> whose found shape is the expected one with _date_modify added,
        /// in INCLUDE (PostgreSQL, SQL Server) or in the key (SQLite): the shape of a database created before the change.
        /// </summary>
        internal static bool DiffersOnlyByDateModify(RedbExpectedIndex expected, RedbIndexShape actual)
        {
            const string column = "_date_modify";
            if (!DateModifyIndexes.Contains(expected.Name))
                return false;
            if (!actual.KeyColumns.Concat(actual.IncludedColumns).Any(c => Norm(c) == column))
                return false;
            var without = new RedbIndexShape
            {
                Name = actual.Name,
                Table = actual.Table,
                IsUnique = actual.IsUnique,
                KeyColumns = actual.KeyColumns.Where(c => Norm(c) != column).ToList(),
                IncludedColumns = actual.IncludedColumns.Where(c => Norm(c) != column).ToList(),
                IsValid = actual.IsValid,
            };
            return SameShape(expected, without);
        }
    }
}
