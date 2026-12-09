using System.Collections.Generic;
using System.Collections.ObjectModel;
using redb.Core.Attributes;

namespace redb.Tests.Integration.Models;

// Collection types at the top of a property, one class per shape. The refused shapes carry no [RedbScheme]: the start
// of a test service syncs every [RedbScheme] class it finds, and a refused shape must not stop it.

public class TopHashSetProps { public HashSet<int>? Value { get; set; } }
public class TopISetProps { public ISet<int>? Value { get; set; } }
public class TopObservableCollectionProps { public ObservableCollection<int>? Value { get; set; } }
public class TopQueueProps { public Queue<int>? Value { get; set; } }
public class TopStackProps { public Stack<int>? Value { get; set; } }
public class TopIReadOnlyListProps { public IReadOnlyList<int>? Value { get; set; } }
public class TopSortedDictionaryProps { public SortedDictionary<string, int>? Value { get; set; } }
public class TopIReadOnlyDictionaryProps { public IReadOnlyDictionary<string, int>? Value { get; set; } }

public class TopListOfIntProps { public List<int>? Value { get; set; } }
public class TopIEnumerableOfLongProps { public IEnumerable<long>? Value { get; set; } }
public class TopIEnumerableOfStringProps { public IEnumerable<string>? Value { get; set; } }
public class TopICollectionOfStringProps { public ICollection<string>? Value { get; set; } }
public class TopIDictionaryProps { public IDictionary<string, int>? Value { get; set; } }

// A supported shape inside a class element, with a refused one beside it.
public class TopHashSetHolder { public string? Label { get; set; } public HashSet<int>? Tags { get; set; } }
public class TopHashSetInElementProps { public List<TopHashSetHolder>? Items { get; set; } }

// Save guard: twin shapes that sync to one String structure, as the refused types did before the refusal existed.
[RedbScheme("TestTopSaveGuardString")]
public class TopSaveGuardStringShape { public string? Value { get; set; } }

[RedbScheme("TestTopSaveGuardElement")]
public class TopSaveGuardElementShape { public List<TopSaveGuardElementHolder>? Items { get; set; } }
public class TopSaveGuardElementHolder { public string? Label { get; set; } public string? Tags { get; set; } }
