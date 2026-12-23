complete -c grepaf -n '__fish_use_subcommand' -a 'ask files auth source sources doctor decision-doctor skill cache workspace'
complete -c grepaf -n '__fish_seen_subcommand_from cache' -a clear
complete -c grepaf -n '__fish_seen_subcommand_from workspace; and not __fish_seen_subcommand_from serve' -a serve
complete -c grepaf -l after-context -r
complete -c grepaf -l agent -r -f -a 'codex claude-code opencode'
complete -c grepaf -l all-artifacts
complete -c grepaf -l allow-incomplete
complete -c grepaf -l allow-live
complete -c grepaf -l answer
complete -c grepaf -l artifact -r
complete -c grepaf -l ask -r
complete -c grepaf -l auto-hybrid-regex
complete -c grepaf -l backend -r -f -a 'http antfly local'
complete -c grepaf -l base-url -r
complete -c grepaf -l batch-size -r
complete -c grepaf -l before-context -r
complete -c grepaf -l binary
complete -c grepaf -l block-buffered
complete -c grepaf -l broad
complete -c grepaf -l byte-offset
complete -c grepaf -l cache-dir -r -a '(__fish_complete_directories)'
complete -c grepaf -l cache-ttl -r
complete -c grepaf -l cached-only
complete -c grepaf -l case-sensitive
complete -c grepaf -l catalog -r
complete -c grepaf -l catalog-table -r
complete -c grepaf -l chunk-lines -r
complete -c grepaf -l color -r -f -a 'auto always never ansi'
complete -c grepaf -l colors -r
complete -c grepaf -l column
complete -c grepaf -l concurrency -r
complete -c grepaf -l context -r
complete -c grepaf -l context-lines -r
complete -c grepaf -l context-separator -r
complete -c grepaf -l count
complete -c grepaf -l count-matches
complete -c grepaf -l crlf
complete -c grepaf -l debug
complete -c grepaf -l decider -r
complete -c grepaf -l decision-batch-wait-ms -r
complete -c grepaf -l decision-concurrency -r
complete -c grepaf -l decision-context -r -f -a 'legacy shared-v1'
complete -c grepaf -l decision-transport -r -f -a 'single antfly-batch'
complete -c grepaf -l dfa-size-limit -r
complete -c grepaf -l dictionary -r
complete -c grepaf -l dictionary-format -r -f -a 'auto raw brotli brotli-google'
complete -c grepaf -l encoding -r -f -a 'auto none utf-8 utf-16le utf-16be utf-32le utf-32be windows-1252 shift_jis euc-jp euc-kr gb18030 big5 iso-2022-jp'
complete -c grepaf -l endpoint -r
complete -c grepaf -l engine -r -f -a 'default auto pcre2'
complete -c grepaf -l exclude -r
complete -c grepaf -l field-context-separator -r
complete -c grepaf -l field-match-separator -r
complete -c grepaf -l file -r
complete -c grepaf -l file-threshold -r
complete -c grepaf -l files
complete -c grepaf -l files-with-matches
complete -c grepaf -l files-without-match
complete -c grepaf -l filter -r
complete -c grepaf -l fixed-strings
complete -c grepaf -l follow
complete -c grepaf -l generate -r -f -a 'man complete-bash complete-zsh complete-fish complete-powershell'
complete -c grepaf -l generator -r
complete -c grepaf -l glob -r
complete -c grepaf -l glob-case-insensitive
complete -c grepaf -l global
complete -c grepaf -l heading
complete -c grepaf -l help
complete -c grepaf -l hidden
complete -c grepaf -l hostname-bin -r
complete -c grepaf -l hyperlink-format -r
complete -c grepaf -l iglob -r
complete -c grepaf -l ignore
complete -c grepaf -l ignore-case
complete -c grepaf -l ignore-dot
complete -c grepaf -l ignore-exclude
complete -c grepaf -l ignore-file -r
complete -c grepaf -l ignore-file-case-insensitive
complete -c grepaf -l ignore-files
complete -c grepaf -l ignore-global
complete -c grepaf -l ignore-parent
complete -c grepaf -l ignore-vcs
complete -c grepaf -l include-dependencies
complete -c grepaf -l include-sensitive
complete -c grepaf -l include-zero
complete -c grepaf -l indexed-media-transport -r -f -a 'inline source'
complete -c grepaf -l invert-match
complete -c grepaf -l json
complete -c grepaf -l json-compact
complete -c grepaf -l library -r
complete -c grepaf -l line-buffered
complete -c grepaf -l line-number
complete -c grepaf -l line-regexp
complete -c grepaf -l max-columns -r
complete -c grepaf -l max-columns-preview
complete -c grepaf -l max-count -r
complete -c grepaf -l max-decompression-window -r
complete -c grepaf -l max-depth -r
complete -c grepaf -l max-dictionary-size -r
complete -c grepaf -l max-file-size -r
complete -c grepaf -l max-files -r
complete -c grepaf -l max-filesize -r
complete -c grepaf -l max-image-bytes -r
complete -c grepaf -l max-image-pixels -r
complete -c grepaf -l max-index-documents -r
complete -c grepaf -l max-output-bytes -r
complete -c grepaf -l max-pending-output -r
complete -c grepaf -l max-regions -r
complete -c grepaf -l max-requests -r -f -a 'unlimited'
complete -c grepaf -l max-result-files -r
complete -c grepaf -l max-source-bytes -r
complete -c grepaf -l max-spill-bytes -r
complete -c grepaf -l media -r -f -a 'text images'
complete -c grepaf -l messages
complete -c grepaf -l mmap
complete -c grepaf -l model -r
complete -c grepaf -l model-revision -r
complete -c grepaf -l models-dir -r -a '(__fish_complete_directories)'
complete -c grepaf -l multiline
complete -c grepaf -l multiline-dotall
complete -c grepaf -l no-cache
complete -c grepaf -l no-config
complete -c grepaf -l no-context-separator
complete -c grepaf -l no-filename
complete -c grepaf -l no-follow
complete -c grepaf -l no-heading
complete -c grepaf -l no-hidden
complete -c grepaf -l no-ignore
complete -c grepaf -l no-ignore-case
complete -c grepaf -l no-ignore-dot
complete -c grepaf -l no-ignore-exclude
complete -c grepaf -l no-ignore-files
complete -c grepaf -l no-ignore-global
complete -c grepaf -l no-ignore-messages
complete -c grepaf -l no-ignore-parent
complete -c grepaf -l no-ignore-vcs
complete -c grepaf -l no-line-number
complete -c grepaf -l no-messages
complete -c grepaf -l no-mmap
complete -c grepaf -l no-pcre2
complete -c grepaf -l no-pcre2-unicode
complete -c grepaf -l no-pre
complete -c grepaf -l no-rank
complete -c grepaf -l no-refine
complete -c grepaf -l no-require-git
complete -c grepaf -l no-search-zip
complete -c grepaf -l no-sort-files
complete -c grepaf -l no-unicode
complete -c grepaf -l not -r
complete -c grepaf -l null
complete -c grepaf -l null-data
complete -c grepaf -l one-file-system
complete -c grepaf -l only -r
complete -c grepaf -l only-matching
complete -c grepaf -l passthru
complete -c grepaf -l path-separator -r
complete -c grepaf -l pcre2
complete -c grepaf -l pcre2-match-limit -r
complete -c grepaf -l pcre2-unicode
complete -c grepaf -l pcre2-version
complete -c grepaf -l pre -r
complete -c grepaf -l pre-glob -r
complete -c grepaf -l pretty
complete -c grepaf -l profile -r
complete -c grepaf -l provider -r -f -a 'antfly openai local custom'
complete -c grepaf -l query -r
complete -c grepaf -l quiet
complete -c grepaf -l refine
complete -c grepaf -l regex-size-limit -r
complete -c grepaf -l regexp -r
complete -c grepaf -l replace -r
complete -c grepaf -l require-complete
complete -c grepaf -l require-git
complete -c grepaf -l retries -r
complete -c grepaf -l search -r
complete -c grepaf -l search-zip
complete -c grepaf -l smart-case
complete -c grepaf -l sort -r -f -a 'none path modified accessed created'
complete -c grepaf -l sort-files
complete -c grepaf -l sortr -r -f -a 'none path modified accessed created'
complete -c grepaf -l source -r -f -a 'all'
complete -c grepaf -l source-principal -r
complete -c grepaf -l stats
complete -c grepaf -l stdin
complete -c grepaf -l stop-on-nonmatch
complete -c grepaf -l table -r
complete -c grepaf -l table-config -r
complete -c grepaf -l table-filter -r
complete -c grepaf -l text
complete -c grepaf -l threads -r
complete -c grepaf -l threshold -r
complete -c grepaf -l timeout-ms -r
complete -c grepaf -l trace
complete -c grepaf -l triage
complete -c grepaf -l trim
complete -c grepaf -l type -r -f -a 'ada agda aidl alire amake asciidoc asm asp ats avro awk bat batch bazel bitbake boxlang brotli buildstream bzip2 c cabal candid carp cbor ceylon cfml clojure cmake cmd cml coffeescript config container coq cpp creole crystal cs csharp cshtml csproj css csv cuda cython d dart devicetree dhall diff dita docker dockercompose dts dvc ebuild edn elisp elixir elm erb erlang fennel fidl fish flatbuffers fortran fsharp fut gap gdscript gleam gn go gprbuild gradle graphql groovy gzip h haml hare haskell hbs hs html hurl hy idris janet java jinja jl js json jsonl julia jupyter k kconfig kotlin lean less license lilypond lisp llvm lock log lua lz4 lzma m4 make mako man markdown matlab md meson minified mint mk ml mojo motoko msbuild nim nix objc objcpp ocaml org pants pascal pdf perl php pkgbuild po pod postscript prolog proto protobuf ps puppet purs py python qmake qml qrc qui r racket raku rdoc readme reasonml red rescript robot rocq rst ruby rust sass scala scdoc seed7 sh slim smarty sml solidity soy spark spec sql ssa stylus sv svelte svg swift swig systemd taskpaper tcl tex texinfo textile tf thrift toml ts twig txt typescript typoscript typst usd v vala vb vcl verilog vhdl vim vimscript vue webidl wgsl wiki xml xz yacc yaml yang z zig zsh zstd '
complete -c grepaf -l type-add -r
complete -c grepaf -l type-clear -r -f -a 'ada agda aidl alire amake asciidoc asm asp ats avro awk bat batch bazel bitbake boxlang brotli buildstream bzip2 c cabal candid carp cbor ceylon cfml clojure cmake cmd cml coffeescript config container coq cpp creole crystal cs csharp cshtml csproj css csv cuda cython d dart devicetree dhall diff dita docker dockercompose dts dvc ebuild edn elisp elixir elm erb erlang fennel fidl fish flatbuffers fortran fsharp fut gap gdscript gleam gn go gprbuild gradle graphql groovy gzip h haml hare haskell hbs hs html hurl hy idris janet java jinja jl js json jsonl julia jupyter k kconfig kotlin lean less license lilypond lisp llvm lock log lua lz4 lzma m4 make mako man markdown matlab md meson minified mint mk ml mojo motoko msbuild nim nix objc objcpp ocaml org pants pascal pdf perl php pkgbuild po pod postscript prolog proto protobuf ps puppet purs py python qmake qml qrc qui r racket raku rdoc readme reasonml red rescript robot rocq rst ruby rust sass scala scdoc seed7 sh slim smarty sml solidity soy spark spec sql ssa stylus sv svelte svg swift swig systemd taskpaper tcl tex texinfo textile tf thrift toml ts twig txt typescript typoscript typst usd v vala vb vcl verilog vhdl vim vimscript vue webidl wgsl wiki xml xz yacc yaml yang z zig zsh zstd '
complete -c grepaf -l type-list
complete -c grepaf -l type-not -r -f -a 'ada agda aidl alire amake asciidoc asm asp ats avro awk bat batch bazel bitbake boxlang brotli buildstream bzip2 c cabal candid carp cbor ceylon cfml clojure cmake cmd cml coffeescript config container coq cpp creole crystal cs csharp cshtml csproj css csv cuda cython d dart devicetree dhall diff dita docker dockercompose dts dvc ebuild edn elisp elixir elm erb erlang fennel fidl fish flatbuffers fortran fsharp fut gap gdscript gleam gn go gprbuild gradle graphql groovy gzip h haml hare haskell hbs hs html hurl hy idris janet java jinja jl js json jsonl julia jupyter k kconfig kotlin lean less license lilypond lisp llvm lock log lua lz4 lzma m4 make mako man markdown matlab md meson minified mint mk ml mojo motoko msbuild nim nix objc objcpp ocaml org pants pascal pdf perl php pkgbuild po pod postscript prolog proto protobuf ps puppet purs py python qmake qml qrc qui r racket raku rdoc readme reasonml red rescript robot rocq rst ruby rust sass scala scdoc seed7 sh slim smarty sml solidity soy spark spec sql ssa stylus sv svelte svg swift swig systemd taskpaper tcl tex texinfo textile tf thrift toml ts twig txt typescript typoscript typst usd v vala vb vcl verilog vhdl vim vimscript vue webidl wgsl wiki xml xz yacc yaml yang z zig zsh zstd '
complete -c grepaf -l unicode
complete -c grepaf -l unit -r -f -a 'line block'
complete -c grepaf -l unrestricted
complete -c grepaf -l url -r
complete -c grepaf -l version
complete -c grepaf -l vimgrep
complete -c grepaf -l with-filename
complete -c grepaf -l word-regexp
complete -c grepaf -l workspace-max-files -r
complete -c grepaf -l workspace-memory-limit -r
complete -c grepaf -l workspace-parallel-open
complete -c grepaf -l workspace-watch
complete -c grepaf -l workspace-watch-limit -r
complete -c grepaf -l workspace-watch-memory-limit -r
complete -c grepaf -l yes
