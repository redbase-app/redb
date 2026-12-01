using System;

namespace redb.Core.Attributes
{
    /// <summary>
    /// Declares a previous name of a Props property, so that the scheme sync renames the stored property instead of
    /// adding a new one and deleting the old one with its values.
    /// <para>
    /// On the sync, a property whose name is not in the database but whose previous name is gets the stored structure
    /// renamed in place: the structure id stays, and with it every stored value. The next sync finds the property under
    /// its name and does nothing. When both the name and a previous name are in the database, the sync stops with
    /// <see cref="Exceptions.RedbRenameConflictException"/> and changes nothing: choosing one of them would lose the
    /// values of the other.
    /// </para>
    /// <para>
    /// The attribute is repeated for a chain of renames (<c>A</c> to <c>B</c> to <c>C</c>: two attributes on
    /// <c>C</c>), so that a database that missed a version is renamed too. The previous names are kept in the
    /// database (<c>_structures._renamed_from</c>): a node that still runs a class with the previous name stops at
    /// its sync with <see cref="Exceptions.RedbRenameConflictException"/> instead of adding the property again and
    /// deleting the renamed one.
    /// </para>
    /// <para>
    /// The attribute stays on the property for good, in the order of the chain, the first name first: the first name
    /// orders the property in the object hash, so the hashes stored before the rename stay valid after it. The sync
    /// checks the first attribute against the history the database keeps and stops with
    /// <see cref="Exceptions.RedbRenameConflictException"/> when they disagree or the attributes are gone. A database
    /// created directly with the renamed class has no history yet, so there the check cannot fire.
    /// </para>
    /// <para>
    /// A freed previous name may be taken by a new property of the same class once the rename is applied. While the
    /// database still stores the previous name and not the current one, the sync stops with an error: the stored
    /// structure could belong to either property.
    /// </para>
    /// <para>
    /// Two properties whose last attributes (the attribute declared last) name each other's current name swap the
    /// names in one step, which the sync refuses from the class alone: swap through a temporary name, one deployment
    /// per rename.
    /// </para>
    /// </summary>
    [AttributeUsage(AttributeTargets.Property, AllowMultiple = true)]
    public sealed class RedbRenameAttribute : Attribute
    {
        /// <summary>The previous name of the property.</summary>
        public string OldName { get; }

        /// <param name="oldName">The previous name of the property.</param>
        public RedbRenameAttribute(string oldName)
        {
            if (string.IsNullOrWhiteSpace(oldName))
                throw new ArgumentException("The previous name of a property cannot be empty", nameof(oldName));
            OldName = oldName;
        }
    }
}
