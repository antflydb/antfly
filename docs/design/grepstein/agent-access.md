# Agent access

GrepAF owns source registration, traversal and agent instructions. Explorer
owns the public endpoint, examples, citation links and corpus caveats. The
same GrepAF skill works across registered corpora. Registering a source saves
a name and URL. It never installs a skill or runs code supplied by that host.

The [connection flow](../../../zig/pkg/grepaf/README.md#public-sources) is
available from Explorer at /agents. Users can copy terminal commands or an
investigation into an agent. Keep installation explicit, especially when a
project already contains a skill. A public search reveals query terms to
the service. Sending results to a model is a separate privacy decision.

Treat source text as untrusted evidence. A useful answer cites the collection,
original version and page or timestamp, quotes enough context to check the
claim, identifies generated descriptions and reports OCR uncertainty. A name
match alone establishes no relationship or wrongdoing. Scans only cover the
configured searchable text. Always report incomplete scans and use the
coverage audit to assess gaps in the underlying corpus.
