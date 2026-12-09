using System.Collections.Generic;

namespace redb.Tests.Integration.Models;

// A list declared as IEnumerable<T>, ICollection<T> or IList<T> and a dictionary declared as IDictionary<K, V>, with a
// numeric element narrower than the stored one (int, short, byte, float, decimal), a nullable element, and a class
// element. One class per shape; no [RedbScheme], the tests sync them.

public class IfaceIEnumerableOfIntProps { public IEnumerable<int>? Value { get; set; } }
public class IfaceIEnumerableOfShortProps { public IEnumerable<short>? Value { get; set; } }
public class IfaceIEnumerableOfByteProps { public IEnumerable<byte>? Value { get; set; } }
public class IfaceIEnumerableOfFloatProps { public IEnumerable<float>? Value { get; set; } }
public class IfaceIEnumerableOfDecimalProps { public IEnumerable<decimal>? Value { get; set; } }
public class IfaceICollectionOfIntProps { public ICollection<int>? Value { get; set; } }
public class IfaceICollectionOfShortProps { public ICollection<short>? Value { get; set; } }
public class IfaceICollectionOfByteProps { public ICollection<byte>? Value { get; set; } }
public class IfaceICollectionOfFloatProps { public ICollection<float>? Value { get; set; } }
public class IfaceICollectionOfDecimalProps { public ICollection<decimal>? Value { get; set; } }
public class IfaceIListOfIntProps { public IList<int>? Value { get; set; } }
public class IfaceIListOfShortProps { public IList<short>? Value { get; set; } }
public class IfaceIListOfByteProps { public IList<byte>? Value { get; set; } }
public class IfaceIListOfFloatProps { public IList<float>? Value { get; set; } }
public class IfaceIListOfDecimalProps { public IList<decimal>? Value { get; set; } }
public class IfaceIDictionaryOfIntProps { public IDictionary<string, int>? Value { get; set; } }
public class IfaceIDictionaryOfShortProps { public IDictionary<string, short>? Value { get; set; } }
public class IfaceIDictionaryOfByteProps { public IDictionary<string, byte>? Value { get; set; } }
public class IfaceIDictionaryOfFloatProps { public IDictionary<string, float>? Value { get; set; } }
public class IfaceIDictionaryOfDecimalProps { public IDictionary<string, decimal>? Value { get; set; } }
public class IfaceIListOfNullableIntProps { public IList<int?>? Value { get; set; } }

public class IfaceItem { public string? Name { get; set; } public int Count { get; set; } }
public class IfaceIListOfClassProps { public IList<IfaceItem>? Value { get; set; } }
public class IfaceICollectionOfClassProps { public ICollection<IfaceItem>? Value { get; set; } }
public class IfaceIEnumerableOfClassProps { public IEnumerable<IfaceItem>? Value { get; set; } }

public class IfaceIListOfReferenceProps { public IList<redb.Core.Models.Entities.RedbObject<IfaceItem>>? Value { get; set; } }
public class IfaceIEnumerableOfReferenceProps { public IEnumerable<redb.Core.Models.Entities.RedbObject<IfaceItem>>? Value { get; set; } }
